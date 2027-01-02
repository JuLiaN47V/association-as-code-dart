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
	"strings"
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

	case "player.verify":
		var d struct {
			PlayerID int64  `json:"player_id"`
			PINHash  string `json:"pin_hash"`
		}
		if err := decode(req.Data, &d); err != nil {
			return nil, err
		}
		if d.PlayerID == 0 {
			return nil, errors.New("player_id is required")
		}
		var isGuest bool
		var storedHash string
		err := a.db.QueryRow(
			`SELECT COALESCE(is_guest, FALSE), pin_hash FROM players WHERE player_id=$1`,
			d.PlayerID,
		).Scan(&isGuest, &storedHash)
		if err != nil {
			return nil, err
		}
		if isGuest {
			return map[string]any{"verified": true, "is_guest": true}, nil
		}
		if d.PINHash == "" {
			return nil, errors.New("player PIN is required")
		}
		if d.PINHash != storedHash {
			return nil, errors.New("incorrect player PIN")
		}
		return map[string]any{"verified": true, "is_guest": false}, nil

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

	case "dartboard.create":
		var d struct {
			Name        string `json:"name"`
			BoardNumber int    `json:"board_number"`
		}
		if err := decode(req.Data, &d); err != nil {
			return nil, err
		}
		d.Name = strings.TrimSpace(d.Name)
		if d.Name == "" {
			return nil, errors.New("name is required")
		}
		if d.BoardNumber <= 0 {
			return nil, errors.New("board_number must be a positive integer")
		}
		var id int64
		err := a.db.QueryRow(`INSERT INTO dartboard(name,board_number) VALUES($1,$2) RETURNING dartboard_id`, d.Name, d.BoardNumber).Scan(&id)
		return map[string]any{"dartboard_id": id}, err

	case "dartboard.list":
		rows, err := a.db.QueryContext(ctx, `
			SELECT dartboard_id, board_number, name
			FROM dartboard
			WHERE is_active=TRUE
			ORDER BY board_number, dartboard_id
		`)
		if err != nil {
			return nil, err
		}
		defer rows.Close()

		dartboards := make([]map[string]any, 0)
		for rows.Next() {
			var id int64
			var boardNumber int
			var name string
			if err := rows.Scan(&id, &boardNumber, &name); err != nil {
				return nil, err
			}
			dartboards = append(dartboards, map[string]any{
				"dartboard_id": id,
				"board_number": boardNumber,
				"name":         name,
			})
		}
		if err := rows.Err(); err != nil {
			return nil, err
		}
		return map[string]any{"dartboards": dartboards}, nil

	case "dartboard.update":
		var d struct {
			DartboardID *int64  `json:"dartboard_id"`
			Name        *string `json:"name"`
			BoardNumber *int    `json:"board_number"`
			IsActive    *bool   `json:"is_active"`
		}
		if err := decode(req.Data, &d); err != nil {
			return nil, err
		}
		if d.DartboardID == nil || *d.DartboardID == 0 {
			return nil, errors.New("dartboard_id is required")
		}
		if d.Name == nil && d.BoardNumber == nil && d.IsActive == nil {
			return nil, errors.New("name, board_number or is_active is required")
		}
		if d.BoardNumber != nil && *d.BoardNumber <= 0 {
			return nil, errors.New("board_number must be a positive integer")
		}
		res, err := a.db.Exec(`
			UPDATE dartboard
			SET name=COALESCE($2,name),
			    board_number=COALESCE($3,board_number),
			    is_active=COALESCE($4,is_active)
			WHERE dartboard_id=$1
		`, *d.DartboardID, d.Name, d.BoardNumber, d.IsActive)
		return affected(res, err)

	case "match.create":
		var d struct {
			StartingScore int    `json:"starting_score"`
			InMode        string `json:"in_mode"`
			OutMode       string `json:"out_mode"`
			DartboardID   int64  `json:"dartboard_id"`
			SetCount      int    `json:"set_count"`
			LegsPerSet    int    `json:"legs_per_set"`
		}
		if err := decode(req.Data, &d); err != nil {
			return nil, err
		}
		if d.DartboardID == 0 {
			return nil, errors.New("dartboard_id is required")
		}
		if d.SetCount <= 0 {
			d.SetCount = 1
		}
		if d.LegsPerSet <= 0 {
			d.LegsPerSet = 5
		}
		var exists bool
		if err := a.db.QueryRow(`SELECT EXISTS(SELECT 1 FROM dartboard WHERE dartboard_id=$1 AND is_active=TRUE)`, d.DartboardID).Scan(&exists); err != nil {
			return nil, err
		}
		if !exists {
			return nil, errors.New("dartboard_id is invalid or inactive")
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
		err := a.db.QueryRow(`INSERT INTO dart_matches(starting_score,in_mode,out_mode,dartboard_id,set_count,legs_per_set,is_active) VALUES($1,$2,$3,$4,$5,$6,TRUE) RETURNING match_id`, d.StartingScore, d.InMode, d.OutMode, d.DartboardID, d.SetCount, d.LegsPerSet).Scan(&id)
		return map[string]any{"match_id": id}, err

	case "match.update":
		var d struct {
			MatchID              int64  `json:"match_id"`
			IsActive             *bool  `json:"is_active"`
			CurrentParticipantID *int64 `json:"current_participant_id"`
			DartboardID          *int64 `json:"dartboard_id"`
		}
		if err := decode(req.Data, &d); err != nil {
			return nil, err
		}
		if d.MatchID == 0 {
			return nil, errors.New("match_id is required")
		}
		if d.IsActive == nil && d.CurrentParticipantID == nil && d.DartboardID == nil {
			return nil, errors.New("is_active, current_participant_id or dartboard_id is required")
		}
		if d.DartboardID != nil {
			var exists bool
			if err := a.db.QueryRow(`SELECT EXISTS(SELECT 1 FROM dartboard WHERE dartboard_id=$1 AND is_active=TRUE)`, *d.DartboardID).Scan(&exists); err != nil {
				return nil, err
			}
			if !exists {
				return nil, errors.New("dartboard_id is invalid or inactive")
			}
		}
		res, err := a.db.Exec(`
			UPDATE dart_matches
			SET is_active=COALESCE($2,is_active),
			    current_participant_id=COALESCE($3,current_participant_id),
			    dartboard_id=COALESCE($4,dartboard_id)
			WHERE match_id=$1
		`, d.MatchID, d.IsActive, d.CurrentParticipantID, d.DartboardID)
		return affected(res, err)

	case "match.close":
		var d struct {
			MatchID  int64  `json:"match_id"`
			PlayerID int64  `json:"player_id"`
			PINHash  string `json:"pin_hash,omitempty"`
		}
		if err := decode(req.Data, &d); err != nil {
			return nil, err
		}
		if d.MatchID == 0 || d.PlayerID == 0 {
			return nil, errors.New("match_id and player_id are required")
		}

		var participantExists bool
		err := a.db.QueryRow(`
			SELECT EXISTS (
				SELECT 1
				FROM dart_match_participants dmp
				JOIN dart_match_participant_players mpp
				  ON mpp.match_id=dmp.match_id
				 AND mpp.participant_id=dmp.participant_id
				WHERE dmp.match_id=$1 AND mpp.player_id=$2
			)
		`, d.MatchID, d.PlayerID).Scan(&participantExists)
		if err != nil {
			return nil, err
		}
		if !participantExists {
			return nil, errors.New("player is not a participant in this match")
		}

		var isGuest bool
		var storedHash string
		err = a.db.QueryRow(
			`SELECT pin_hash, COALESCE(is_guest, FALSE) FROM players WHERE player_id=$1`,
			d.PlayerID,
		).Scan(&storedHash, &isGuest)
		if err != nil {
			return nil, err
		}
		if !isGuest {
			if d.PINHash == "" {
				return nil, errors.New("player PIN is required")
			}
			if storedHash != d.PINHash {
				return nil, errors.New("incorrect player PIN")
			}
		}

		res, err := a.db.Exec(
			`UPDATE dart_matches SET is_active=FALSE WHERE match_id=$1 AND is_active=TRUE`,
			d.MatchID,
		)
		return affected(res, err)

	case "participant.create":
		var d struct {
			MatchID  int64  `json:"match_id"`
			PlayerID *int64 `json:"player_id"`
			TeamID   *int64 `json:"team_id"`
			PINHash  string `json:"pin_hash"`
		}
		if err := decode(req.Data, &d); err != nil {
			return nil, err
		}
		if d.MatchID == 0 || (d.PlayerID == nil) == (d.TeamID == nil) {
			return nil, errors.New("match_id and exactly one of player_id or team_id are required")
		}
		if d.PlayerID != nil {
			var isGuest bool
			var storedHash string
			err := a.db.QueryRow(
				`SELECT COALESCE(is_guest, FALSE), pin_hash FROM players WHERE player_id=$1`,
				*d.PlayerID,
			).Scan(&isGuest, &storedHash)
			if err != nil {
				return nil, err
			}
			if !isGuest {
				if d.PINHash == "" {
					return nil, errors.New("player PIN is required")
				}
				if d.PINHash != storedHash {
					return nil, errors.New("incorrect player PIN")
				}
			}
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
			DartsUsed     int   `json:"darts_used"`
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
		if d.ScoreNumber == 0 {
			err := a.db.QueryRow(`
				SELECT COALESCE(MAX(score_number), 0) + 1
				FROM dart_scores
				WHERE leg_id=$1 AND player_id=$2
			`, d.LegID, d.PlayerID).Scan(&d.ScoreNumber)
			if err != nil {
				return nil, err
			}
		}

		var outMode string
		if err := a.db.QueryRow(
			`SELECT out_mode FROM dart_matches WHERE match_id=$1`,
			d.MatchID,
		).Scan(&outMode); err != nil {
			return nil, err
		}
		if outMode == "DOUBLE" {
			var startingScore int
			if err := a.db.QueryRow(
				`SELECT starting_score FROM dart_matches WHERE match_id=$1`,
				d.MatchID,
			).Scan(&startingScore); err != nil {
				return nil, err
			}
			var thrown int
			if err := a.db.QueryRow(`
				SELECT COALESCE(SUM(dt.points * dt.multiplier),0)
				FROM dart_scores ds
				JOIN dart_throws dt ON dt.dart_score_id=ds.score_id
				WHERE ds.match_id=$1 AND ds.leg_id=$2 AND ds.player_id=$3
			`, d.MatchID, d.LegID, d.PlayerID).Scan(&thrown); err != nil {
				return nil, err
			}
			total := 0
			for _, t := range d.Throws {
				total += t.Points * t.Multiplier
			}
			remaining := startingScore - thrown - total
			if remaining == 1 {
				return nil, errors.New("1 point cannot remain with double-out")
			}
			if remaining == 0 {
				if d.DartsUsed < 1 || d.DartsUsed > 3 {
					return nil, errors.New("darts_used is required when a player reaches zero")
				}
				if !validDoubleCheckout(remaining+total, d.DartsUsed) {
					return nil, fmt.Errorf("checkout of %d is not possible with %d dart(s)", remaining+total, d.DartsUsed)
				}
			}
		}
		if d.DartsUsed == 0 {
			var startingScore int
			if err := a.db.QueryRow(`SELECT starting_score FROM dart_matches WHERE match_id=$1`, d.MatchID).Scan(&startingScore); err != nil {
				return nil, err
			}
			var thrown int
			if err := a.db.QueryRow(`
				SELECT COALESCE(SUM(dt.points * dt.multiplier),0)
				FROM dart_scores ds
				JOIN dart_throws dt ON dt.dart_score_id=ds.score_id
				WHERE ds.match_id=$1 AND ds.leg_id=$2 AND ds.player_id=$3
			`, d.MatchID, d.LegID, d.PlayerID).Scan(&thrown); err != nil {
				return nil, err
			}
			total := 0
			for _, t := range d.Throws {
				total += t.Points * t.Multiplier
			}
			if startingScore-thrown == total {
				return nil, errors.New("darts_used is required when a player reaches zero")
			}
			d.DartsUsed = 3
		}
		if d.DartsUsed < 1 || d.DartsUsed > 3 {
			return nil, errors.New("darts_used must be between 1 and 3")
		}
		tx, err := a.db.Begin()
		if err != nil {
			return nil, err
		}
		defer tx.Rollback()
		var scoreID int64
		err = tx.QueryRow(`INSERT INTO dart_scores(match_id,leg_id,participant_id,player_id,score_number,darts_used) VALUES($1,$2,$3,$4,$5,$6) RETURNING score_id`, d.MatchID, d.LegID, d.ParticipantID, d.PlayerID, d.ScoreNumber, d.DartsUsed).Scan(&scoreID)
		if err != nil {
			return nil, err
		}
		for _, t := range d.Throws {
			_, err = tx.Exec(`INSERT INTO dart_throws(dart_score_id,throw_number,points,multiplier) VALUES($1,$2,$3,$4)`, scoreID, t.ThrowNumber, t.Points, t.Multiplier)
			if err != nil {
				return nil, err
			}
		}

		var startingScore int
		if err = tx.QueryRow(`SELECT starting_score FROM dart_matches WHERE match_id=$1`, d.MatchID).Scan(&startingScore); err != nil {
			return nil, err
		}
		var thrownBefore int
		if err = tx.QueryRow(`
			SELECT COALESCE(SUM(dt.points * dt.multiplier),0)
			FROM dart_scores ds
			JOIN dart_throws dt ON dt.dart_score_id=ds.score_id
			WHERE ds.score_id<>$1 AND ds.match_id=$2 AND ds.leg_id=$3 AND ds.player_id=$4
		`, scoreID, d.MatchID, d.LegID, d.PlayerID).Scan(&thrownBefore); err != nil {
			return nil, err
		}
		currentVisit := 0
		for _, t := range d.Throws {
			currentVisit += t.Points * t.Multiplier
		}

		if startingScore-thrownBefore-currentVisit == 0 {
			if _, err = tx.Exec(`UPDATE dart_leg SET winner_participant_id=$2 WHERE leg_id=$1`, d.LegID, d.ParticipantID); err != nil {
				return nil, err
			}

			var setID int
			var legsPerSet int
			var setCount int
			if err = tx.QueryRow(`
				SELECT dl.set_id, dm.legs_per_set, dm.set_count
				FROM dart_leg dl
				JOIN dart_matches dm ON dm.match_id=dl.match_id
				WHERE dl.leg_id=$1
			`, d.LegID).Scan(&setID, &legsPerSet, &setCount); err != nil {
				return nil, err
			}

			var legWins int
			if err = tx.QueryRow(`
				SELECT COUNT(*) FROM dart_leg
				WHERE set_id=$1 AND winner_participant_id=$2
			`, setID, d.ParticipantID).Scan(&legWins); err != nil {
				return nil, err
			}

			setWon := legWins > legsPerSet/2
			if setWon {
				if _, err = tx.Exec(`UPDATE dart_set SET winner_participant_id=$2 WHERE set_id=$1`, setID, d.ParticipantID); err != nil {
					return nil, err
				}
			}

			var setWins int
			if err = tx.QueryRow(`
				SELECT COUNT(*) FROM dart_set
				WHERE match_id=$1 AND winner_participant_id=$2
			`, d.MatchID, d.ParticipantID).Scan(&setWins); err != nil {
				return nil, err
			}

			var opponentParticipantID int64
			if err = tx.QueryRow(`
				SELECT participant_id FROM dart_match_participants
				WHERE match_id=$1 AND participant_id<>$2
				ORDER BY participant_id
				LIMIT 1
			`, d.MatchID, d.ParticipantID).Scan(&opponentParticipantID); err != nil && !errors.Is(err, sql.ErrNoRows) {
				return nil, err
			}
			if opponentParticipantID == 0 {
				opponentParticipantID = d.ParticipantID
			}

			matchWon := setWins > setCount/2
			if matchWon {
				if _, err = tx.Exec(`UPDATE dart_matches SET is_active=FALSE, current_participant_id=$2 WHERE match_id=$1`, d.MatchID, d.ParticipantID); err != nil {
					return nil, err
				}
			} else if setWon {
				var setNum int
				if err = tx.QueryRow(`SELECT set_num FROM dart_set WHERE set_id=$1`, setID).Scan(&setNum); err != nil {
					return nil, err
				}
				var newSetID int
				if err = tx.QueryRow(`INSERT INTO dart_set(match_id,set_num) VALUES($1,$2) RETURNING set_id`, d.MatchID, setNum+1).Scan(&newSetID); err != nil {
					return nil, err
				}
				var newLegID int
				if err = tx.QueryRow(`INSERT INTO dart_leg(match_id,set_id,leg_num) VALUES($1,$2,$3) RETURNING leg_id`, d.MatchID, newSetID, 1).Scan(&newLegID); err != nil {
					return nil, err
				}
				if _, err = tx.Exec(`UPDATE dart_matches SET current_participant_id=$2 WHERE match_id=$1`, d.MatchID, opponentParticipantID); err != nil {
					return nil, err
				}
			} else {
				var legNum int
				if err = tx.QueryRow(`SELECT leg_num FROM dart_leg WHERE leg_id=$1`, d.LegID).Scan(&legNum); err != nil {
					return nil, err
				}
				var newLegID int
				if err = tx.QueryRow(`INSERT INTO dart_leg(match_id,set_id,leg_num) VALUES($1,$2,$3) RETURNING leg_id`, d.MatchID, setID, legNum+1).Scan(&newLegID); err != nil {
					return nil, err
				}
				if _, err = tx.Exec(`UPDATE dart_matches SET current_participant_id=$2 WHERE match_id=$1`, d.MatchID, opponentParticipantID); err != nil {
					return nil, err
				}
			}
		}
		if err = tx.Commit(); err != nil {
			return nil, err
		}
		return map[string]any{"score_id": scoreID}, nil

	case "score.undo":
		var d struct {
			MatchID int64 `json:"match_id"`
		}
		if err := decode(req.Data, &d); err != nil {
			return nil, err
		}
		if d.MatchID == 0 {
			return nil, errors.New("match_id is required")
		}

		tx, err := a.db.Begin()
		if err != nil {
			return nil, err
		}
		defer tx.Rollback()

		var scoreID int64
		var legID int64
		var participantID int64
		err = tx.QueryRow(`
			SELECT score_id, leg_id, participant_id
			FROM dart_scores
			WHERE match_id=$1
			ORDER BY score_id DESC
			LIMIT 1
		`, d.MatchID).Scan(&scoreID, &legID, &participantID)
		if errors.Is(err, sql.ErrNoRows) {
			return nil, errors.New("no throw to undo")
		}
		if err != nil {
			return nil, err
		}

		if _, err = tx.Exec(`DELETE FROM dart_scores WHERE score_id=$1`, scoreID); err != nil {
			return nil, err
		}
		if _, err = tx.Exec(
			`UPDATE dart_matches SET current_participant_id=$2 WHERE match_id=$1`,
			d.MatchID,
			participantID,
		); err != nil {
			return nil, err
		}
		if err = tx.Commit(); err != nil {
			return nil, err
		}

		return map[string]any{
			"score_id":       scoreID,
			"leg_id":         legID,
			"participant_id": participantID,
		}, nil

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
			DartboardID   int64     `json:"dartboard_id"`
			BoardNumber   int       `json:"board_number"`
			DartboardName string    `json:"dartboard_name"`
			SetCount      int       `json:"set_count"`
			LegsPerSet    int       `json:"legs_per_set"`
			IsActive      bool      `json:"is_active"`
			CreatedAt     time.Time `json:"created_at"`
		}
		err := a.db.QueryRow(`
			SELECT dm.match_id, dm.starting_score, dm.in_mode, dm.out_mode,
			       dm.dartboard_id, db.board_number, db.name, dm.set_count, dm.legs_per_set,
			       dm.is_active, dm.created_at
			FROM dart_matches dm
			JOIN dartboard db ON db.dartboard_id=dm.dartboard_id
			WHERE dm.match_id=$1
		`, d.MatchID).Scan(&m.MatchID, &m.StartingScore, &m.InMode, &m.OutMode, &m.DartboardID, &m.BoardNumber, &m.DartboardName, &m.SetCount, &m.LegsPerSet, &m.IsActive, &m.CreatedAt)
		return m, err

	case "match.history":
		var d struct {
			MatchID int64 `json:"match_id"`
		}
		if err := decode(req.Data, &d); err != nil {
			return nil, err
		}
		if d.MatchID == 0 {
			return nil, errors.New("match_id is required")
		}

		var legID int64
		err := a.db.QueryRow(`
			SELECT dl.leg_id
			FROM dart_leg dl
			JOIN dart_set ds ON ds.set_id=dl.set_id
			WHERE dl.match_id=$1
			ORDER BY ds.set_num DESC, dl.leg_num DESC
			LIMIT 1
		`, d.MatchID).Scan(&legID)
		if errors.Is(err, sql.ErrNoRows) {
			return map[string]any{"leg_id": 0, "history": []map[string]any{}}, nil
		}
		if err != nil {
			return nil, err
		}

		rows, err := a.db.Query(`
			SELECT ds.score_id, ds.score_number, ds.player_id,
			       p.name, COALESCE(ds.darts_used, 3),
			       COALESCE(SUM(dt.points * dt.multiplier), 0)
			FROM dart_scores ds
			JOIN players p ON p.player_id=ds.player_id
			LEFT JOIN dart_throws dt ON dt.dart_score_id=ds.score_id
			WHERE ds.match_id=$1 AND ds.leg_id=$2
			GROUP BY ds.score_id, ds.score_number, ds.player_id, ds.darts_used, p.name
			ORDER BY ds.score_id
		`, d.MatchID, legID)
		if err != nil {
			return nil, err
		}
		defer rows.Close()

		history := make([]map[string]any, 0)
		for rows.Next() {
			var scoreID int64
			var scoreNumber int
			var playerID int64
			var playerName string
			var dartsUsed int
			var total int
			if err := rows.Scan(&scoreID, &scoreNumber, &playerID, &playerName, &dartsUsed, &total); err != nil {
				return nil, err
			}
			history = append(history, map[string]any{
				"score_id":     scoreID,
				"score_number": scoreNumber,
				"player_id":    playerID,
				"name":         playerName,
				"darts_used":   dartsUsed,
				"total":        total,
				"darts_label":  dartsLabel(dartsUsed),
			})
		}
		if err := rows.Err(); err != nil {
			return nil, err
		}

		return map[string]any{
			"leg_id":  legID,
			"history": history,
		}, nil

	case "match.list":
		return listActiveMatches(ctx, a.db)

	case "match.result":
		var d struct {
			MatchID int64 `json:"match_id"`
		}
		if err := decode(req.Data, &d); err != nil {
			return nil, err
		}
		if d.MatchID == 0 {
			return nil, errors.New("match_id is required")
		}

		var startingScore int
		var inMode string
		var outMode string
		var setCount int
		var legsPerSet int
		var isActive bool
		var dartboardID int64
		var boardNumber int
		var dartboardName string
		err := a.db.QueryRow(`
			SELECT dm.starting_score, dm.in_mode, dm.out_mode,
			       dm.set_count, dm.legs_per_set, dm.is_active,
			       dm.dartboard_id, db.board_number, db.name
			FROM dart_matches dm
			JOIN dartboard db ON db.dartboard_id=dm.dartboard_id
			WHERE dm.match_id=$1
		`, d.MatchID).Scan(
			&startingScore, &inMode, &outMode,
			&setCount, &legsPerSet, &isActive,
			&dartboardID, &boardNumber, &dartboardName,
		)
		if err != nil {
			return nil, err
		}

		participantRows, err := a.db.Query(`
			SELECT dmp.participant_id
			FROM dart_match_participants dmp
			WHERE dmp.match_id=$1
			ORDER BY dmp.participant_id
		`, d.MatchID)
		if err != nil {
			return nil, err
		}
		defer participantRows.Close()

		players := make([]map[string]any, 0)
		winnerParticipantID := int64(0)
		winnerName := ""
		winnerSets := 0
		loserSets := 0
		for participantRows.Next() {
			var participantID int64
			if err := participantRows.Scan(&participantID); err != nil {
				return nil, err
			}
			var playerID int64
			var playerName string
			if err := a.db.QueryRow(`
				SELECT p.player_id, p.name
				FROM dart_match_participant_players mpp
				JOIN players p ON p.player_id=mpp.player_id
				WHERE mpp.match_id=$1 AND mpp.participant_id=$2
				ORDER BY p.player_id
				LIMIT 1
			`, d.MatchID, participantID).Scan(&playerID, &playerName); err != nil {
				return nil, err
			}
			var setsWon int
			if err := a.db.QueryRow(`
				SELECT COUNT(*) FROM dart_set
				WHERE match_id=$1 AND winner_participant_id=$2
			`, d.MatchID, participantID).Scan(&setsWon); err != nil {
				return nil, err
			}
			players = append(players, map[string]any{
				"name":     playerName,
				"sets_won": setsWon,
			})
			if setsWon > winnerSets {
				winnerSets = setsWon
				winnerParticipantID = participantID
				winnerName = playerName
			} else {
				loserSets = setsWon
			}
		}
		if err := participantRows.Err(); err != nil {
			return nil, err
		}

		return map[string]any{
			"match_id":              d.MatchID,
			"is_active":             isActive,
			"starting_score":        startingScore,
			"in_mode":               inMode,
			"out_mode":              outMode,
			"dartboard_id":          dartboardID,
			"board_number":          boardNumber,
			"dartboard_name":        dartboardName,
			"set_count":             setCount,
			"legs_per_set":          legsPerSet,
			"winner_participant_id": winnerParticipantID,
			"winner_name":           winnerName,
			"winner_sets":           winnerSets,
			"loser_sets":            loserSets,
			"players":               players,
		}, nil

	default:
		return nil, fmt.Errorf("unknown action %q", req.Action)
	}
}

func dartsLabel(dartsUsed int) string {
	if dartsUsed == 1 {
		return "1 Dart"
	}
	return fmt.Sprintf("%d Darts", dartsUsed)
}

func validDoubleCheckout(checkout, dartsUsed int) bool {
	if checkout <= 0 || dartsUsed < 1 || dartsUsed > 3 {
		return false
	}

	regular := make([]int, 0, 80)
	for segment := 1; segment <= 20; segment++ {
		regular = append(regular, segment, segment*2, segment*3)
	}
	regular = append(regular, 25, 50)

	doubleValues := make([]int, 0, 21)
	for segment := 1; segment <= 20; segment++ {
		doubleValues = append(doubleValues, segment*2)
	}
	doubleValues = append(doubleValues, 50)

	var search func(dart, remaining int) bool
	search = func(dart, remaining int) bool {
		if dart == dartsUsed {
			for _, value := range doubleValues {
				if value == remaining {
					return true
				}
			}
			return false
		}
		for _, value := range regular {
			if value <= remaining && search(dart+1, remaining-value) {
				return true
			}
		}
		return false
	}

	if dartsUsed == 1 {
		for _, value := range doubleValues {
			if value == checkout {
				return true
			}
		}
		return false
	}
	return search(1, checkout)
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
		SELECT dm.match_id, dm.starting_score, dm.in_mode, dm.out_mode,
		       dm.current_participant_id, dm.dartboard_id, db.board_number, db.name,
		       dm.set_count, dm.legs_per_set, dm.created_at
		FROM dart_matches dm
		JOIN dartboard db ON db.dartboard_id=dm.dartboard_id
		WHERE dm.is_active=TRUE
		ORDER BY dm.created_at DESC, dm.match_id DESC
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
		dartboardID          int64
		boardNumber          int
		dartboardName        string
		setCount             int
		legsPerSet           int
		createdAt            time.Time
	}
	matchRows := make([]matchRow, 0)
	for rows.Next() {
		var m matchRow
		if err := rows.Scan(&m.matchID, &m.startingScore, &m.inMode, &m.outMode, &m.currentParticipantID, &m.dartboardID, &m.boardNumber, &m.dartboardName, &m.setCount, &m.legsPerSet, &m.createdAt); err != nil {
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
		requirePIN := false
		history := make([]map[string]any, 0)
		if currentLegID.Valid {
			historyRows, err := db.QueryContext(ctx, `
				SELECT ds.score_id, ds.score_number, ds.player_id, ds.darts_used,
				       p.name, COALESCE(SUM(dt.points * dt.multiplier), 0)
				FROM dart_scores ds
				JOIN players p ON p.player_id=ds.player_id
				JOIN dart_throws dt ON dt.dart_score_id=ds.score_id
				WHERE ds.match_id=$1 AND ds.leg_id=$2
				GROUP BY ds.score_id, ds.score_number, ds.player_id, ds.darts_used, p.name
				ORDER BY ds.score_id
			`, m.matchID, currentLegID.Int64)
			if err != nil {
				return nil, err
			}
			for historyRows.Next() {
				var scoreID int64
				var scoreNumber int
				var playerID int64
				var dartsUsed int
				var playerName string
				var total int
				if err := historyRows.Scan(&scoreID, &scoreNumber, &playerID, &dartsUsed, &playerName, &total); err != nil {
					historyRows.Close()
					return nil, err
				}
				history = append(history, map[string]any{
					"score_id":     scoreID,
					"score_number": scoreNumber,
					"player_id":    playerID,
					"name":         playerName,
					"total":        total,
					"darts_used":   dartsUsed,
					"darts_label":  dartsLabel(dartsUsed),
				})
			}
			if err := historyRows.Err(); err != nil {
				historyRows.Close()
				return nil, err
			}
			historyRows.Close()
		}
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
				SELECT p.player_id, p.name, COALESCE(p.is_guest, FALSE)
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
				var isGuest bool
				if err := playerRows.Scan(&playerID, &playerName, &isGuest); err != nil {
					playerRows.Close()
					return nil, err
				}
				if !isGuest {
					requirePIN = true
				}

				points := m.startingScore
				averageVisit := 0.0
				var visitCount int
				var visitTotal int
				if currentLegID.Valid {
					var thrown int
					err := db.QueryRowContext(ctx, `
						SELECT COALESCE(SUM(dt.points * dt.multiplier),0)
						FROM dart_scores ds
						JOIN dart_throws dt ON dt.dart_score_id=ds.score_id
						WHERE ds.match_id=$1 AND ds.leg_id=$2 AND ds.player_id=$3
					`, m.matchID, currentLegID.Int64, playerID).Scan(&thrown)
					if err != nil {
						playerRows.Close()
						return nil, err
					}
					points -= thrown

					if err := db.QueryRowContext(ctx, `
						SELECT COUNT(*), COALESCE(SUM(total_points),0)
						FROM (
							SELECT ds.score_id,
							       COALESCE(SUM(dt.points * dt.multiplier),0) AS total_points
							FROM dart_scores ds
							JOIN dart_throws dt ON dt.dart_score_id=ds.score_id
							WHERE ds.match_id=$1 AND ds.leg_id=$2 AND ds.player_id=$3
							GROUP BY ds.score_id
						) AS player_visits
					`, m.matchID, currentLegID.Int64, playerID).Scan(&visitCount, &visitTotal); err != nil {
						playerRows.Close()
						return nil, err
					}
					if visitCount > 0 {
						averageVisit = float64(visitTotal) / float64(visitCount)
					}
				}

				isCurrent := participantID == currentParticipantID
				if isCurrent && currentPlayerName == "" {
					currentPlayerName = playerName
				}
				players = append(players, map[string]any{
					"player_id":      playerID,
					"participant_id": participantID,
					"name":           playerName,
					"points":         points,
					"sets_won":       setsWon,
					"legs_won":       legsWon,
					"is_current":     isCurrent,
					"is_guest":       isGuest,
					"average_visit":  fmt.Sprintf("%.2f", averageVisit),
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
			"dartboard_id":   m.dartboardID,
			"board_number":   m.boardNumber,
			"dartboard_name": m.dartboardName,
			"is_active":      true,
			"require_pin":    requirePIN,
			"created_at":     m.createdAt,
			"set_count":      m.setCount,
			"legs_per_set":   m.legsPerSet,
			"current_player": currentPlayerName,
			"current_leg_id": currentLegID.Int64,
			"history":        history,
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
