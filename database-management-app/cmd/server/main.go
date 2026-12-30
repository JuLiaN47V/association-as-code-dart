package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
	amqp "github.com/rabbitmq/amqp091-go"
)

type Request struct {
	RequestID string          `json:"request_id"`
	Action    string          `json:"action"`
	Data      json.RawMessage `json:"data"`
}

type Response struct {
	RequestID string `json:"request_id,omitempty"`
	Success   bool   `json:"success"`
	Data      any    `json:"data,omitempty"`
	Error     string `json:"error,omitempty"`
}

type App struct {
	db *sql.DB
}

type Player struct {
	PlayerID int    `json:"player_id"`
	Name     string `json:"name"`
	IsGuest  bool   `json:"is_guest"`
}

func main() {
	log.SetFlags(log.LstdFlags | log.LUTC)

	dbURL := mustEnv("DATABASE_URL")
	amqpURL := mustEnv("RABBITMQ_URL")
	queue := env("RABBITMQ_COMMAND_QUEUE", "database.commands")
	prefetch := 10

	db, err := sql.Open("pgx", dbURL)
	if err != nil {
		log.Fatalf("open PostgreSQL: %v", err)
	}
	defer db.Close()

	db.SetMaxOpenConns(20)
	db.SetMaxIdleConns(5)
	db.SetConnMaxLifetime(30 * time.Minute)

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	if err := db.PingContext(ctx); err != nil {
		log.Fatalf("connect PostgreSQL: %v", err)
	}

	conn, err := amqp.Dial(amqpURL)
	if err != nil {
		log.Fatalf("connect RabbitMQ: %v", err)
	}
	defer conn.Close()

	ch, err := conn.Channel()
	if err != nil {
		log.Fatalf("open RabbitMQ channel: %v", err)
	}
	defer ch.Close()

	if err := ch.Qos(prefetch, 0, false); err != nil {
		log.Fatalf("set RabbitMQ QoS: %v", err)
	}

	_, err = ch.QueueDeclare(queue, true, false, false, false, nil)
	if err != nil {
		log.Fatalf("declare command queue: %v", err)
	}

	deliveries, err := ch.Consume(queue, "", false, false, false, false, nil)
	if err != nil {
		log.Fatalf("consume command queue: %v", err)
	}

	app := &App{db: db}
	log.Printf("database management app listening on queue %q", queue)

	for {
		select {
		case <-ctx.Done():
			log.Println("shutdown requested")
			return
		case msg, ok := <-deliveries:
			if !ok {
				log.Fatal("RabbitMQ delivery channel closed")
			}
			app.handleDelivery(ch, msg)
		}
	}
}

func (a *App) handleDelivery(ch *amqp.Channel, msg amqp.Delivery) {
	var req Request
	var resp Response

	if err := json.Unmarshal(msg.Body, &req); err != nil {
		resp = Response{Success: false, Error: "invalid JSON request: " + err.Error()}
	} else {
		resp.RequestID = req.RequestID
		data, err := a.execute(context.Background(), req)
		if err != nil {
			resp.Success = false
			resp.Error = err.Error()
		} else {
			resp.Success = true
			resp.Data = data
		}
	}

	body, marshalErr := json.Marshal(resp)
	if marshalErr != nil {
		log.Printf("marshal response: %v", marshalErr)
		_ = msg.Nack(false, false)
		return
	}

	// A reply_to queue is required for request-response communication.
	if msg.ReplyTo != "" {
		err := ch.Publish("", msg.ReplyTo, false, false, amqp.Publishing{
			ContentType:   "application/json",
			CorrelationId: msg.CorrelationId,
			MessageId:     msg.MessageId,
			Body:          body,
			DeliveryMode:  amqp.Transient,
		})
		if err != nil {
			log.Printf("publish response: %v", err)
			_ = msg.Nack(false, true)
			return
		}
	} else {
		log.Printf("request %q has no reply_to; result: %s", req.RequestID, body)
	}

	if err := msg.Ack(false); err != nil {
		log.Printf("ack message: %v", err)
	}
}

func (a *App) execute(ctx context.Context, req Request) (any, error) {
	if len(req.Data) == 0 {
		req.Data = json.RawMessage("{}")
	}

	switch req.Action {
	case "player.create":
		var d struct {
			Name    string `json:"name"`
			PINHash string `json:"pin_hash"`
			IsGuest bool   `json:"is_guest"`
		}
		if err := decode(req.Data, &d); err != nil {
			return nil, err
		}
		if d.Name == "" || d.PINHash == "" {
			return nil, errors.New("name and pin_hash are required")
		}
		var id int64
		err := a.db.QueryRow(`INSERT INTO players(name,pin_hash,is_guest) VALUES($1,$2,$3) RETURNING player_id`, d.Name, d.PINHash, d.IsGuest).Scan(&id)
		return map[string]any{"player_id": id}, err

	case "player.update":
		var d struct {
			PlayerID int64   `json:"player_id"`
			Name     *string `json:"name"`
			PINHash  *string `json:"pin_hash"`
			IsGuest  *bool   `json:"is_guest"`
		}
		if err := decode(req.Data, &d); err != nil {
			return nil, err
		}
		if d.PlayerID == 0 {
			return nil, errors.New("player_id is required")
		}
		res, err := a.db.Exec(`UPDATE players SET name=COALESCE($2,name), pin_hash=COALESCE($3,pin_hash), is_guest=COALESCE($4,is_guest) WHERE player_id=$1`, d.PlayerID, d.Name, d.PINHash, d.IsGuest)
		return affected(res, err)

	case "player.delete":
		var d struct {
			PlayerID int64 `json:"player_id"`
		}
		if err := decode(req.Data, &d); err != nil {
			return nil, err
		}
		res, err := a.db.Exec(`DELETE FROM players WHERE player_id=$1`, d.PlayerID)
		return affected(res, err)

	case "player.get":
		var d struct {
			PlayerID int64 `json:"player_id"`
		}
		if err := decode(req.Data, &d); err != nil {
			return nil, err
		}
		var out struct {
			PlayerID int64        `json:"player_id"`
			Name     string       `json:"name"`
			IsGuest  sql.NullBool `json:"is_guest"`
		}
		err := a.db.QueryRow(`SELECT player_id,name,is_guest FROM players WHERE player_id=$1`, d.PlayerID).Scan(&out.PlayerID, &out.Name, &out.IsGuest)
		return out, err

	case "player.list":
		return listPlayers(ctx, a.db)

	case "team.create":
		var d struct {
			Name string `json:"name"`
		}
		if err := decode(req.Data, &d); err != nil {
			return nil, err
		}
		if d.Name == "" {
			return nil, errors.New("name is required")
		}
		var id int64
		err := a.db.QueryRow(`INSERT INTO teams(name) VALUES($1) RETURNING team_id`, d.Name).Scan(&id)
		return map[string]any{"team_id": id}, err

	case "team.add_player":
		var d struct {
			TeamID   int64 `json:"team_id"`
			PlayerID int64 `json:"player_id"`
		}
		if err := decode(req.Data, &d); err != nil {
			return nil, err
		}
		_, err := a.db.Exec(`INSERT INTO team_players(team_id,player_id) VALUES($1,$2) ON CONFLICT DO NOTHING`, d.TeamID, d.PlayerID)
		return map[string]any{"added": err == nil}, err

	case "team.remove_player":
		var d struct {
			TeamID   int64 `json:"team_id"`
			PlayerID int64 `json:"player_id"`
		}
		if err := decode(req.Data, &d); err != nil {
			return nil, err
		}
		res, err := a.db.Exec(`DELETE FROM team_players WHERE team_id=$1 AND player_id=$2`, d.TeamID, d.PlayerID)
		return affected(res, err)

	case "match.create":
		var d struct {
			StartingScore int    `json:"starting_score"`
			InMode        string `json:"in_mode"`
			OutMode       string `json:"out_mode"`
		}
		if err := decode(req.Data, &d); err != nil {
			return nil, err
		}
		if d.StartingScore == 0 {
			d.StartingScore = 501
		}
		if d.InMode == "" {
			d.InMode = "SINGLE"
		}
		if d.OutMode == "" {
			d.OutMode = "DOUBLE"
		}
		var id int64
		err := a.db.QueryRow(`INSERT INTO dart_matches(starting_score,in_mode,out_mode,is_active) VALUES($1,$2,$3,TRUE) RETURNING match_id`, d.StartingScore, d.InMode, d.OutMode).Scan(&id)
		return map[string]any{"match_id": id}, err

	case "match.update":
		var d struct {
			MatchID              int64  `json:"match_id"`
			IsActive             *bool  `json:"is_active"`
			CurrentParticipantID *int64 `json:"current_participant_id"`
		}
		if err := decode(req.Data, &d); err != nil {
			return nil, err
		}
		if d.MatchID == 0 {
			return nil, errors.New("match_id is required")
		}
		if d.IsActive == nil && d.CurrentParticipantID == nil {
			return nil, errors.New("is_active or current_participant_id is required")
		}
		res, err := a.db.Exec(`
			UPDATE dart_matches
			SET is_active=COALESCE($2,is_active),
			    current_participant_id=COALESCE($3,current_participant_id)
			WHERE match_id=$1
		`, d.MatchID, d.IsActive, d.CurrentParticipantID)
		return affected(res, err)

	case "participant.create":
		var d struct {
			MatchID  int64  `json:"match_id"`
			PlayerID *int64 `json:"player_id"`
			TeamID   *int64 `json:"team_id"`
		}
		if err := decode(req.Data, &d); err != nil {
			return nil, err
		}
		if d.MatchID == 0 || (d.PlayerID == nil) == (d.TeamID == nil) {
			return nil, errors.New("match_id and exactly one of player_id or team_id are required")
		}
		tx, err := a.db.Begin()
		if err != nil {
			return nil, err
		}
		defer tx.Rollback()
		var participantID int64
		err = tx.QueryRow(`INSERT INTO dart_match_participants(match_id,player_id,team_id) VALUES($1,$2,$3) RETURNING participant_id`, d.MatchID, d.PlayerID, d.TeamID).Scan(&participantID)
		if err != nil {
			return nil, err
		}
		if d.PlayerID != nil {
			_, err = tx.Exec(`INSERT INTO dart_match_participant_players(match_id,participant_id,player_id) VALUES($1,$2,$3)`, d.MatchID, participantID, *d.PlayerID)
		} else {
			_, err = tx.Exec(`INSERT INTO dart_match_participant_players(match_id,participant_id,player_id) SELECT $1,$2,player_id FROM team_players WHERE team_id=$3`, d.MatchID, participantID, *d.TeamID)
		}
		if err != nil {
			return nil, err
		}
		if err = tx.Commit(); err != nil {
			return nil, err
		}
		return map[string]any{"participant_id": participantID}, nil

	case "set.create":
		var d struct {
			MatchID int64 `json:"match_id"`
			SetNum  int   `json:"set_num"`
		}
		if err := decode(req.Data, &d); err != nil {
			return nil, err
		}
		var id int64
		err := a.db.QueryRow(`INSERT INTO dart_set(match_id,set_num) VALUES($1,$2) RETURNING set_id`, d.MatchID, d.SetNum).Scan(&id)
		return map[string]any{"set_id": id}, err

	case "set.update":
		var d struct {
			SetID               int64  `json:"set_id"`
			WinnerParticipantID *int64 `json:"winner_participant_id"`
		}
		if err := decode(req.Data, &d); err != nil {
			return nil, err
		}
		if d.SetID == 0 || d.WinnerParticipantID == nil {
			return nil, errors.New("set_id and winner_participant_id are required")
		}
		res, err := a.db.Exec(`UPDATE dart_set SET winner_participant_id=$2 WHERE set_id=$1`, d.SetID, *d.WinnerParticipantID)
		return affected(res, err)

	case "leg.create":
		var d struct {
			MatchID int64 `json:"match_id"`
			SetID   int64 `json:"set_id"`
			LegNum  int   `json:"leg_num"`
		}
		if err := decode(req.Data, &d); err != nil {
			return nil, err
		}
		var id int64
		err := a.db.QueryRow(`INSERT INTO dart_leg(match_id,set_id,leg_num) VALUES($1,$2,$3) RETURNING leg_id`, d.MatchID, d.SetID, d.LegNum).Scan(&id)
		return map[string]any{"leg_id": id}, err

	case "leg.update":
		var d struct {
			LegID               int64  `json:"leg_id"`
			WinnerParticipantID *int64 `json:"winner_participant_id"`
		}
		if err := decode(req.Data, &d); err != nil {
			return nil, err
		}
		if d.LegID == 0 || d.WinnerParticipantID == nil {
			return nil, errors.New("leg_id and winner_participant_id are required")
		}
		res, err := a.db.Exec(`UPDATE dart_leg SET winner_participant_id=$2 WHERE leg_id=$1`, d.LegID, *d.WinnerParticipantID)
		return affected(res, err)

	case "score.create":
		var d struct {
			MatchID       int64 `json:"match_id"`
			LegID         int64 `json:"leg_id"`
			ParticipantID int64 `json:"participant_id"`
			PlayerID      int64 `json:"player_id"`
			ScoreNumber   int   `json:"score_number"`
			Throws        []struct {
				ThrowNumber int `json:"throw_number"`
				Points      int `json:"points"`
				Multiplier  int `json:"multiplier"`
			} `json:"throws"`
		}
		if err := decode(req.Data, &d); err != nil {
			return nil, err
		}
		if len(d.Throws) > 3 {
			return nil, errors.New("a score cannot contain more than three throws")
		}
		tx, err := a.db.Begin()
		if err != nil {
			return nil, err
		}
		defer tx.Rollback()
		var scoreID int64
		err = tx.QueryRow(`INSERT INTO dart_scores(match_id,leg_id,participant_id,player_id,score_number) VALUES($1,$2,$3,$4,$5) RETURNING score_id`, d.MatchID, d.LegID, d.ParticipantID, d.PlayerID, d.ScoreNumber).Scan(&scoreID)
		if err != nil {
			return nil, err
		}
		for _, t := range d.Throws {
			_, err = tx.Exec(`INSERT INTO dart_throws(dart_score_id,throw_number,points,multiplier) VALUES($1,$2,$3,$4)`, scoreID, t.ThrowNumber, t.Points, t.Multiplier)
			if err != nil {
				return nil, err
			}
		}
		if err = tx.Commit(); err != nil {
			return nil, err
		}
		return map[string]any{"score_id": scoreID}, nil

	case "match.get":
		var d struct {
			MatchID int64 `json:"match_id"`
		}
		if err := decode(req.Data, &d); err != nil {
			return nil, err
		}
		var m struct {
			MatchID       int64     `json:"match_id"`
			StartingScore int       `json:"starting_score"`
			InMode        string    `json:"in_mode"`
			OutMode       string    `json:"out_mode"`
			IsActive      bool      `json:"is_active"`
			CreatedAt     time.Time `json:"created_at"`
		}
		err := a.db.QueryRow(`SELECT match_id,starting_score,in_mode,out_mode,is_active,created_at FROM dart_matches WHERE match_id=$1`, d.MatchID).Scan(&m.MatchID, &m.StartingScore, &m.InMode, &m.OutMode, &m.IsActive, &m.CreatedAt)
		return m, err

	case "match.list":
		return listActiveMatches(ctx, a.db)

	default:
		return nil, fmt.Errorf("unknown action %q", req.Action)
	}
}

func decode(raw json.RawMessage, dst any) error {
	if err := json.Unmarshal(raw, dst); err != nil {
		return fmt.Errorf("invalid data: %w", err)
	}
	return nil
}

func affected(res sql.Result, err error) (any, error) {
	if err != nil {
		return nil, err
	}
	n, _ := res.RowsAffected()
	return map[string]any{"affected_rows": n}, nil
}

func env(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
func mustEnv(key string) string {
	v := os.Getenv(key)
	if v == "" {
		log.Fatalf("environment variable %s is required", key)
	}
	return v
}

func listActiveMatches(ctx context.Context, db *sql.DB) (map[string]any, error) {
	rows, err := db.QueryContext(ctx, `
		SELECT match_id, starting_score, in_mode, out_mode, current_participant_id, created_at
		FROM dart_matches
		WHERE is_active=TRUE
		ORDER BY created_at DESC, match_id DESC
	`)
	if err != nil {
		return nil, err
	}

	type matchRow struct {
		matchID              int64
		startingScore        int
		inMode               string
		outMode              string
		currentParticipantID sql.NullInt64
		createdAt            time.Time
	}
	matchRows := make([]matchRow, 0)
	for rows.Next() {
		var m matchRow
		if err := rows.Scan(&m.matchID, &m.startingScore, &m.inMode, &m.outMode, &m.currentParticipantID, &m.createdAt); err != nil {
			rows.Close()
			return nil, err
		}
		matchRows = append(matchRows, m)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, err
	}
	rows.Close()

	matches := make([]map[string]any, 0, len(matchRows))
	for _, m := range matchRows {
		var currentLegID sql.NullInt64
		err := db.QueryRowContext(ctx, `
			SELECT dl.leg_id
			FROM dart_leg dl
			JOIN dart_set ds ON ds.set_id=dl.set_id
			WHERE dl.match_id=$1
			ORDER BY ds.set_num DESC, dl.leg_num DESC
			LIMIT 1
		`, m.matchID).Scan(&currentLegID)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return nil, err
		}

		participantRows, err := db.QueryContext(ctx, `
			SELECT participant_id
			FROM dart_match_participants
			WHERE match_id=$1
			ORDER BY participant_id
		`, m.matchID)
		if err != nil {
			return nil, err
		}
		participantIDs := make([]int64, 0)
		for participantRows.Next() {
			var participantID int64
			if err := participantRows.Scan(&participantID); err != nil {
				participantRows.Close()
				return nil, err
			}
			participantIDs = append(participantIDs, participantID)
		}
		if err := participantRows.Err(); err != nil {
			participantRows.Close()
			return nil, err
		}
		participantRows.Close()

		currentParticipantID := int64(0)
		if m.currentParticipantID.Valid {
			currentParticipantID = m.currentParticipantID.Int64
		} else if len(participantIDs) > 0 {
			currentParticipantID = participantIDs[0]
		}

		players := make([]map[string]any, 0)
		currentPlayerName := ""
		for _, participantID := range participantIDs {
			var setsWon int
			if err := db.QueryRowContext(ctx, `
				SELECT COUNT(*) FROM dart_set
				WHERE match_id=$1 AND winner_participant_id=$2
			`, m.matchID, participantID).Scan(&setsWon); err != nil {
				return nil, err
			}
			var legsWon int
			if err := db.QueryRowContext(ctx, `
				SELECT COUNT(*) FROM dart_leg
				WHERE match_id=$1 AND winner_participant_id=$2
			`, m.matchID, participantID).Scan(&legsWon); err != nil {
				return nil, err
			}

			playerRows, err := db.QueryContext(ctx, `
				SELECT p.player_id, p.name
				FROM dart_match_participant_players mpp
				JOIN players p ON p.player_id=mpp.player_id
				WHERE mpp.match_id=$1 AND mpp.participant_id=$2
				ORDER BY p.name, p.player_id
			`, m.matchID, participantID)
			if err != nil {
				return nil, err
			}
			for playerRows.Next() {
				var playerID int64
				var playerName string
				if err := playerRows.Scan(&playerID, &playerName); err != nil {
					playerRows.Close()
					return nil, err
				}

				points := m.startingScore
				if currentLegID.Valid {
					var thrown int
					err := db.QueryRowContext(ctx, `
						SELECT COALESCE(SUM(dt.points),0)
						FROM dart_scores ds
						JOIN dart_throws dt ON dt.dart_score_id=ds.score_id
						WHERE ds.match_id=$1 AND ds.leg_id=$2 AND ds.player_id=$3
					`, m.matchID, currentLegID.Int64, playerID).Scan(&thrown)
					if err != nil {
						playerRows.Close()
						return nil, err
					}
					points -= thrown
				}

				isCurrent := participantID == currentParticipantID
				if isCurrent && currentPlayerName == "" {
					currentPlayerName = playerName
				}
				players = append(players, map[string]any{
					"player_id":  playerID,
					"name":       playerName,
					"points":     points,
					"sets_won":   setsWon,
					"legs_won":   legsWon,
					"is_current": isCurrent,
				})
			}
			if err := playerRows.Err(); err != nil {
				playerRows.Close()
				return nil, err
			}
			playerRows.Close()
		}

		matches = append(matches, map[string]any{
			"match_id":       m.matchID,
			"starting_score": m.startingScore,
			"in_mode":        m.inMode,
			"out_mode":       m.outMode,
			"is_active":      true,
			"created_at":     m.createdAt,
			"current_player": currentPlayerName,
			"players":        players,
		})
	}

	return map[string]any{"matches": matches}, nil
}

func listPlayers(ctx context.Context, db *sql.DB) (map[string]any, error) {
	rows, err := db.QueryContext(ctx, `
        SELECT player_id, name, is_guest
        FROM players
        ORDER BY name ASC
    `)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	players := make([]Player, 0)

	for rows.Next() {
		var player Player

		if err := rows.Scan(
			&player.PlayerID,
			&player.Name,
			&player.IsGuest,
		); err != nil {
			return nil, err
		}

		players = append(players, player)
	}

	if err := rows.Err(); err != nil {
		return nil, err
	}

	return map[string]any{
		"players": players,
	}, nil
}
