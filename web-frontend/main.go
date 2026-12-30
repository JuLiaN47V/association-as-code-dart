package main

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	amqp "github.com/rabbitmq/amqp091-go"
)

type App struct {
	rabbitMQURL  string
	commandQueue string
}

type Command struct {
	RequestID string         `json:"request_id"`
	Action    string         `json:"action"`
	Data      map[string]any `json:"data"`
}

type Response struct {
	RequestID string         `json:"request_id"`
	Success   bool           `json:"success"`
	Data      map[string]any `json:"data,omitempty"`
	Error     string         `json:"error,omitempty"`
}

type PlayerForm struct {
	Name    string `form:"name" binding:"required"`
	PIN     string `form:"pin" binding:"required"`
	IsGuest bool   `form:"is_guest"`
}

func main() {
	app := &App{
		rabbitMQURL:  env("RABBITMQ_URL", "amqp://darts:change-me@localhost:5672/"),
		commandQueue: env("RABBITMQ_COMMAND_QUEUE", "database.commands"),
	}

	router := gin.Default()

	router.LoadHTMLGlob("templates/*.html")
	router.Static("/static", "./static")

	router.GET("/", app.showPlayerForm)
	router.POST("/players", app.createPlayer)

	router.GET("/matches/new", app.showNewMatch)
	router.POST("/matches", app.createMatch)

	address := env("HTTP_ADDR", ":8080")

	log.Printf("Web frontend listening on %s", address)

	if err := router.Run(address); err != nil {
		log.Fatal(err)
	}
}

func (app *App) showPlayerForm(c *gin.Context) {
	app.showIndex(c, http.StatusOK, gin.H{})
}

func (app *App) showIndex(c *gin.Context, status int, data gin.H) {
	ctx, cancel := context.WithTimeout(c.Request.Context(), 10*time.Second)
	defer cancel()

	response, err := app.sendAction(ctx, "match.list", map[string]any{})
	if err != nil {
		data["match_error"] = "Aktive Matches konnten nicht geladen werden: " + err.Error()
		c.HTML(status, "index.html", data)
		return
	}
	if !response.Success {
		data["match_error"] = response.Error
		c.HTML(status, "index.html", data)
		return
	}

	data["matches"] = response.Data["matches"]
	c.HTML(status, "index.html", data)
}

func (app *App) createPlayer(c *gin.Context) {
	var form PlayerForm

	if err := c.ShouldBind(&form); err != nil {
		app.showIndex(c, http.StatusBadRequest, gin.H{
			"error": "Please fill in all required fields.",
		})
		return
	}

	form.Name = strings.TrimSpace(form.Name)

	if form.Name == "" || form.PIN == "" {
		app.showIndex(c, http.StatusBadRequest, gin.H{
			"error": "Name and PIN are required.",
		})
		return
	}

	// Temporary example hashing.
	// Use Argon2id or bcrypt for production PIN storage.
	hash := sha256.Sum256([]byte(form.PIN))
	pinHash := hex.EncodeToString(hash[:])

	requestID, err := generateRequestID()
	if err != nil {
		app.showIndex(c, http.StatusInternalServerError, gin.H{
			"error": "Could not generate request ID.",
		})
		return
	}

	command := Command{
		RequestID: requestID,
		Action:    "player.create",
		Data: map[string]any{
			"name":     form.Name,
			"pin_hash": pinHash,
			"is_guest": form.IsGuest,
		},
	}

	ctx, cancel := context.WithTimeout(c.Request.Context(), 10*time.Second)
	defer cancel()

	response, err := app.sendCommand(ctx, command)

	if err != nil {
		log.Printf("RabbitMQ request failed: %v", err)

		app.showIndex(c, http.StatusBadGateway, gin.H{
			"error": "Could not communicate with the database service: " + err.Error(),
		})
		return
	}

	if !response.Success {
		app.showIndex(c, http.StatusBadRequest, gin.H{
			"error": "Database error: " + response.Error,
		})
		return
	}

	app.showIndex(c, http.StatusOK, gin.H{
		"success": fmt.Sprintf("Player %q created successfully!", form.Name),
	})
}

func (app *App) sendCommand(
	ctx context.Context,
	command Command,
) (Response, error) {

	var response Response

	// Connect to RabbitMQ.
	connection, err := amqp.Dial(app.rabbitMQURL)
	if err != nil {
		return response, fmt.Errorf("RabbitMQ connection: %w", err)
	}
	defer connection.Close()

	channel, err := connection.Channel()
	if err != nil {
		return response, fmt.Errorf("RabbitMQ channel: %w", err)
	}
	defer channel.Close()

	// Ensure the command queue exists.
	_, err = channel.QueueDeclare(
		app.commandQueue,
		true,
		false,
		false,
		false,
		nil,
	)
	if err != nil {
		return response, fmt.Errorf("command queue: %w", err)
	}

	// Create a temporary exclusive reply queue.
	replyQueue, err := channel.QueueDeclare(
		"",
		false,
		true,
		true,
		false,
		nil,
	)
	if err != nil {
		return response, fmt.Errorf("reply queue: %w", err)
	}

	replies, err := channel.Consume(
		replyQueue.Name,
		"",
		true,
		true,
		false,
		false,
		nil,
	)
	if err != nil {
		return response, fmt.Errorf("consume replies: %w", err)
	}

	body, err := json.Marshal(command)
	if err != nil {
		return response, err
	}

	// Publish command to the database management service.
	err = channel.PublishWithContext(
		ctx,
		"",
		app.commandQueue,
		false,
		false,
		amqp.Publishing{
			ContentType:   "application/json",
			CorrelationId: command.RequestID,
			ReplyTo:       replyQueue.Name,
			Body:          body,
		},
	)
	if err != nil {
		return response, fmt.Errorf("publish command: %w", err)
	}

	// Wait for the matching response.
	for {
		select {
		case <-ctx.Done():
			return response, errors.New("database response timeout")

		case message, ok := <-replies:
			if !ok {
				return response, errors.New("reply channel closed")
			}

			if message.CorrelationId != command.RequestID {
				continue
			}

			if err := json.Unmarshal(message.Body, &response); err != nil {
				return response, fmt.Errorf("decode response: %w", err)
			}

			return response, nil
		}
	}
}

func generateRequestID() (string, error) {
	bytes := make([]byte, 16)

	if _, err := rand.Read(bytes); err != nil {
		return "", err
	}

	return hex.EncodeToString(bytes), nil
}

func env(key, fallback string) string {
	value := os.Getenv(key)
	if value == "" {
		return fallback
	}
	return value
}

func (app *App) sendAction(
	ctx context.Context,
	action string,
	data map[string]any,
) (Response, error) {
	requestID, err := generateRequestID()
	if err != nil {
		return Response{}, err
	}

	return app.sendCommand(ctx, Command{
		RequestID: requestID,
		Action:    action,
		Data:      data,
	})
}

func (app *App) showNewMatch(c *gin.Context) {
	ctx, cancel := context.WithTimeout(c.Request.Context(), 10*time.Second)
	defer cancel()

	response, err := app.sendAction(ctx, "player.list", map[string]any{})
	if err != nil {
		c.HTML(http.StatusBadGateway, "matches.html", gin.H{
			"error": "Spieler konnten nicht geladen werden: " + err.Error(),
		})
		return
	}

	if !response.Success {
		c.HTML(http.StatusBadGateway, "matches.html", gin.H{
			"error": response.Error,
		})
		return
	}

	players, ok := response.Data["players"]
	if !ok {
		c.HTML(http.StatusInternalServerError, "matches.html", gin.H{
			"error": "Die Spielerliste hat ein unerwartetes Format.",
		})
		return
	}

	c.HTML(http.StatusOK, "matches.html", gin.H{
		"players": players,
	})
}

func (app *App) createMatch(c *gin.Context) {
	playerIDs := c.PostFormArray("player_ids")

	if len(playerIDs) < 2 {
		c.HTML(http.StatusBadRequest, "matches.html", gin.H{
			"error": "Bitte wähle mindestens zwei Spieler aus.",
		})
		return
	}

	// Spieler-IDs validieren.
	selectedPlayers := make([]int, 0, len(playerIDs))
	seen := make(map[int]bool)

	for _, value := range playerIDs {
		id, err := strconv.Atoi(value)
		if err != nil || id <= 0 || seen[id] {
			c.HTML(http.StatusBadRequest, "matches.html", gin.H{
				"error": "Ungültige Spielerauswahl.",
			})
			return
		}

		seen[id] = true
		selectedPlayers = append(selectedPlayers, id)
	}

	startingScore, err := strconv.Atoi(c.DefaultPostForm("starting_score", "501"))
	if err != nil || (startingScore != 301 && startingScore != 501 && startingScore != 701 && startingScore != 1001) {
		c.HTML(http.StatusBadRequest, "matches.html", gin.H{
			"error": "Ungültige Startpunktzahl.",
		})
		return
	}

	inMode := c.DefaultPostForm("in_mode", "SINGLE")
	outMode := c.DefaultPostForm("out_mode", "DOUBLE")

	if inMode != "SINGLE" && inMode != "DOUBLE" {
		c.HTML(http.StatusBadRequest, "matches.html", gin.H{
			"error": "Ungültiger In-Modus.",
		})
		return
	}

	if outMode != "SINGLE" && outMode != "DOUBLE" {
		c.HTML(http.StatusBadRequest, "matches.html", gin.H{
			"error": "Ungültiger Out-Modus.",
		})
		return
	}

	ctx, cancel := context.WithTimeout(c.Request.Context(), 30*time.Second)
	defer cancel()

	// 1. Match erstellen.
	matchResponse, err := app.sendAction(ctx, "match.create", map[string]any{
		"starting_score": startingScore,
		"in_mode":        inMode,
		"out_mode":       outMode,
	})

	if err != nil || !matchResponse.Success {
		message := "Match konnte nicht erstellt werden."
		if err != nil {
			message += " " + err.Error()
		} else {
			message += " " + matchResponse.Error
		}

		c.HTML(http.StatusBadGateway, "matches.html", gin.H{
			"error": message,
		})
		return
	}

	matchID, ok := numericID(matchResponse.Data["match_id"])
	if !ok {
		c.String(http.StatusInternalServerError,
			"Match wurde erstellt, aber die match_id fehlt in der Antwort.")
		return
	}

	// 2. Ausgewählte Spieler als Teilnehmer hinzufügen.
	for _, playerID := range selectedPlayers {
		participantResponse, err := app.sendAction(ctx, "participant.create", map[string]any{
			"match_id":  matchID,
			"player_id": playerID,
		})

		if err != nil || !participantResponse.Success {
			message := "Teilnehmer konnte nicht hinzugefügt werden."
			if err != nil {
				message += " " + err.Error()
			} else {
				message += " " + participantResponse.Error
			}

			c.String(http.StatusBadGateway,
				"Match %d wurde erstellt, aber die Einrichtung ist unvollständig: %s",
				matchID, message)
			return
		}

		if playerID == selectedPlayers[0] {
			participantID, ok := numericID(participantResponse.Data["participant_id"])
			if ok {
				_, _ = app.sendAction(ctx, "match.update", map[string]any{
					"match_id":               matchID,
					"current_participant_id": participantID,
				})
			}
		}
	}

	// 3. Erstes Set erstellen.
	setResponse, err := app.sendAction(ctx, "set.create", map[string]any{
		"match_id": matchID,
		"set_num":  1,
	})

	if err != nil || !setResponse.Success {
		c.String(http.StatusBadGateway,
			"Match %d wurde erstellt, aber das erste Set konnte nicht angelegt werden.",
			matchID)
		return
	}

	setID, ok := numericID(setResponse.Data["set_id"])
	if !ok {
		c.String(http.StatusInternalServerError,
			"Match %d wurde erstellt, aber die set_id fehlt in der Antwort.",
			matchID)
		return
	}

	// 4. Erstes Leg erstellen.
	legResponse, err := app.sendAction(ctx, "leg.create", map[string]any{
		"match_id": matchID,
		"set_id":   setID,
		"leg_num":  1,
	})

	if err != nil || !legResponse.Success {
		c.String(http.StatusBadGateway,
			"Match %d und Set %d wurden erstellt, aber das erste Leg konnte nicht angelegt werden.",
			matchID, setID)
		return
	}

	c.HTML(http.StatusOK, "matches.html", gin.H{
		"success": fmt.Sprintf(
			"Match #%d wurde erfolgreich mit %d Spielern gestartet!",
			matchID,
			len(selectedPlayers),
		),
	})
}

func numericID(value any) (int, bool) {
	switch v := value.(type) {
	case float64:
		return int(v), v > 0
	case int:
		return v, v > 0
	case int64:
		return int(v), v > 0
	case json.Number:
		id, err := v.Int64()
		return int(id), err == nil && id > 0
	default:
		return 0, false
	}
}
