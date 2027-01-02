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
	"net/url"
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

type DartboardForm struct {
	Name        string `form:"name" binding:"required"`
	BoardNumber int    `form:"board_number" binding:"required"`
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
	router.GET("/players", app.showPlayers)

	router.GET("/matches", app.showMatches)
	router.GET("/matches/new", app.showNewMatch)
	router.GET("/matches/:match_id", app.showMatch)
	router.POST("/matches/:match_id/scores", app.addMatchScore)
	router.POST("/matches/:match_id/scores/undo", app.undoMatchScore)
	router.POST("/matches", app.createMatch)
	router.POST("/matches/:match_id/close", app.closeMatch)

	router.GET("/dartboards", app.showDartboards)
	router.POST("/dartboards", app.createDartboard)
	router.GET("/statistics", app.showStatistics)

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

func (app *App) showMatches(c *gin.Context) {
	ctx, cancel := context.WithTimeout(c.Request.Context(), 10*time.Second)
	defer cancel()

	response, err := app.sendAction(ctx, "match.list", map[string]any{})
	if err != nil {
		c.HTML(http.StatusBadGateway, "matches_list.html", gin.H{
			"match_error": "Matches konnten nicht geladen werden: " + err.Error(),
		})
		return
	}
	if !response.Success {
		c.HTML(http.StatusBadGateway, "matches_list.html", gin.H{
			"match_error": response.Error,
		})
		return
	}

	c.HTML(http.StatusOK, "matches_list.html", gin.H{
		"matches": response.Data["matches"],
		"error":   c.Query("error"),
		"success": c.Query("success"),
	})
}

func (app *App) showMatch(c *gin.Context) {
	matchID, err := strconv.ParseInt(c.Param("match_id"), 10, 64)
	if err != nil || matchID <= 0 {
		c.Redirect(http.StatusSeeOther, "/matches?error=Ungültige+Match-ID")
		return
	}

	ctx, cancel := context.WithTimeout(c.Request.Context(), 10*time.Second)
	defer cancel()

	response, err := app.sendAction(ctx, "match.list", map[string]any{})
	if err != nil || !response.Success {
		message := "Match konnte nicht geladen werden."
		if err != nil {
			message += " " + err.Error()
		} else {
			message += " " + response.Error
		}
		c.HTML(http.StatusBadGateway, "match_play.html", gin.H{"error": message})
		return
	}

	matches, _ := response.Data["matches"].([]any)
	for _, value := range matches {
		match, ok := value.(map[string]any)
		if !ok {
			continue
		}
		id, ok := numericID(match["match_id"])
		if ok && int64(id) == matchID {
			historyCtx, historyCancel := context.WithTimeout(c.Request.Context(), 10*time.Second)
			historyResponse, historyErr := app.sendAction(historyCtx, "match.history", map[string]any{
				"match_id": matchID,
			})
			historyCancel()
			if historyErr == nil && historyResponse.Success {
				if legID, ok := numericID(historyResponse.Data["leg_id"]); ok {
					match["current_leg_id"] = legID
				}
				if history, ok := historyResponse.Data["history"]; ok {
					match["history"] = history
				}
			}
			c.HTML(http.StatusOK, "match_play.html", gin.H{
				"match":   match,
				"error":   c.Query("error"),
				"success": c.Query("success"),
			})
			return
		}
	}

	resultCtx, resultCancel := context.WithTimeout(c.Request.Context(), 10*time.Second)
	resultResponse, resultErr := app.sendAction(resultCtx, "match.result", map[string]any{
		"match_id": matchID,
	})
	resultCancel()
	if resultErr == nil && resultResponse.Success {
		c.HTML(http.StatusOK, "match_result.html", gin.H{
			"match": resultResponse.Data,
		})
		return
	}

	c.Redirect(http.StatusSeeOther, "/matches?error="+url.QueryEscape("Match wurde nicht gefunden oder ist geschlossen"))
}

func (app *App) addMatchScore(c *gin.Context) {
	matchID, err := strconv.ParseInt(c.Param("match_id"), 10, 64)
	if err != nil || matchID <= 0 {
		c.Redirect(http.StatusSeeOther, "/matches?error=Ungültige+Match-ID")
		return
	}

	playerID, err := strconv.ParseInt(c.PostForm("player_id"), 10, 64)
	if err != nil || playerID <= 0 {
		c.Redirect(http.StatusSeeOther, fmt.Sprintf("/matches/%d?error=%s", matchID, url.QueryEscape("Ungültiger Spieler")))
		return
	}
	participantID, err := strconv.ParseInt(c.PostForm("participant_id"), 10, 64)
	if err != nil || participantID <= 0 {
		c.Redirect(http.StatusSeeOther, fmt.Sprintf("/matches/%d?error=%s", matchID, url.QueryEscape("Ungültiger Teilnehmer")))
		return
	}
	legID, err := strconv.ParseInt(c.PostForm("leg_id"), 10, 64)
	if err != nil || legID <= 0 {
		c.Redirect(http.StatusSeeOther, fmt.Sprintf("/matches/%d?error=%s", matchID, url.QueryEscape("Kein aktives Leg")))
		return
	}

	total, err := strconv.Atoi(c.PostForm("visit_total"))
	if err != nil || total < 0 || total > 180 {
		c.Redirect(http.StatusSeeOther, fmt.Sprintf("/matches/%d?error=%s", matchID, url.QueryEscape("Ungültige Gesamtzahl der Aufnahme")))
		return
	}

	dartsUsed, _ := strconv.Atoi(c.PostForm("darts_used"))

	throws := []map[string]any{
		{"throw_number": 1, "points": total, "multiplier": 1},
	}

	ctx, cancel := context.WithTimeout(c.Request.Context(), 10*time.Second)
	defer cancel()

	matchCtx, matchCancel := context.WithTimeout(c.Request.Context(), 10*time.Second)
	defer matchCancel()
	matchResponse, matchErr := app.sendAction(matchCtx, "match.list", map[string]any{})
	if matchErr == nil && matchResponse.Success {
		for _, value := range matchResponse.Data["matches"].([]any) {
			match, ok := value.(map[string]any)
			if !ok {
				continue
			}
			id, ok := numericID(match["match_id"])
			if !ok || int64(id) != matchID {
				continue
			}
			outMode, _ := match["out_mode"].(string)
			players, _ := match["players"].([]any)
			for _, playerValue := range players {
				player, ok := playerValue.(map[string]any)
				if !ok {
					continue
				}
				id, ok := numericID(player["player_id"])
				if ok && int64(id) == playerID {
					points, ok := numericID(player["points"])
					if ok && outMode == "DOUBLE" && points-int(total) == 1 {
						c.Redirect(http.StatusSeeOther, fmt.Sprintf("/matches/%d?error=%s", matchID, url.QueryEscape("1 Punkt kann im Double-Out-Modus nicht übrig bleiben")))
						return
					}
				}
			}
		}
	}

	response, err := app.sendAction(ctx, "score.create", map[string]any{
		"match_id":       matchID,
		"leg_id":         legID,
		"participant_id": participantID,
		"player_id":      playerID,
		"score_number":   0,
		"darts_used":     dartsUsed,
		"throws":         throws,
	})
	if err != nil || !response.Success {
		message := "Score konnte nicht gespeichert werden."
		if err != nil {
			message += " " + err.Error()
		} else {
			message += " " + response.Error
		}
		c.Redirect(http.StatusSeeOther, fmt.Sprintf("/matches/%d?error=%s", matchID, url.QueryEscape(message)))
		return
	}

	listCtx, listCancel := context.WithTimeout(c.Request.Context(), 10*time.Second)
	defer listCancel()
	listResponse, listErr := app.sendAction(listCtx, "match.list", map[string]any{})
	if listErr == nil && listResponse.Success {
		for _, value := range listResponse.Data["matches"].([]any) {
			match := value.(map[string]any)
			id, _ := numericID(match["match_id"])
			if int64(id) != matchID {
				continue
			}
			players, _ := match["players"].([]any)
			currentIndex := -1
			for i, playerValue := range players {
				player := playerValue.(map[string]any)
				if isCurrent, _ := player["is_current"].(bool); isCurrent {
					currentIndex = i
					break
				}
			}
			if currentIndex >= 0 && len(players) > 0 {
				next := (currentIndex + 1) % len(players)
				nextPlayer := players[next].(map[string]any)
				nextParticipantID, _ := numericID(nextPlayer["participant_id"])
				_, _ = app.sendAction(ctx, "match.update", map[string]any{
					"match_id":               matchID,
					"current_participant_id": nextParticipantID,
				})
			}
			break
		}
	}

	c.Redirect(http.StatusSeeOther, fmt.Sprintf("/matches/%d?success=%s", matchID, url.QueryEscape(fmt.Sprintf("Wurf gespeichert: %d Punkte", total))))
}

func (app *App) undoMatchScore(c *gin.Context) {
	matchID, err := strconv.ParseInt(c.Param("match_id"), 10, 64)
	if err != nil || matchID <= 0 {
		c.Redirect(http.StatusSeeOther, "/matches?error=Ungültige+Match-ID")
		return
	}

	ctx, cancel := context.WithTimeout(c.Request.Context(), 10*time.Second)
	defer cancel()

	response, err := app.sendAction(ctx, "score.undo", map[string]any{
		"match_id": matchID,
	})
	if err != nil {
		c.Redirect(http.StatusSeeOther, fmt.Sprintf("/matches/%d?error=%s", matchID, url.QueryEscape("Wurf konnte nicht zurückgenommen werden: "+err.Error())))
		return
	}
	if !response.Success {
		c.Redirect(http.StatusSeeOther, fmt.Sprintf("/matches/%d?error=%s", matchID, url.QueryEscape(response.Error)))
		return
	}

	c.Redirect(http.StatusSeeOther, fmt.Sprintf("/matches/%d?success=%s", matchID, url.QueryEscape("Letzte Aufnahme wurde zurückgenommen")))
}

func (app *App) closeMatch(c *gin.Context) {
	matchID, err := strconv.ParseInt(c.Param("match_id"), 10, 64)
	if err != nil || matchID <= 0 {
		c.Redirect(http.StatusSeeOther, "/matches?error=Ungültige+Match-ID")
		return
	}

	playerID, err := strconv.ParseInt(c.PostForm("player_id"), 10, 64)
	if err != nil || playerID <= 0 {
		c.Redirect(http.StatusSeeOther, "/matches?error=Bitte+wähle+einen+Spieler")
		return
	}

	pin := c.PostForm("pin")
	pinHash := ""
	if strings.TrimSpace(pin) != "" {
		hash := sha256.Sum256([]byte(pin))
		pinHash = hex.EncodeToString(hash[:])
	}

	ctx, cancel := context.WithTimeout(c.Request.Context(), 10*time.Second)
	defer cancel()

	response, err := app.sendAction(ctx, "match.close", map[string]any{
		"match_id":  matchID,
		"player_id": playerID,
		"pin_hash":  pinHash,
	})
	if err != nil {
		c.Redirect(http.StatusSeeOther, "/matches?error="+url.QueryEscape("Match konnte nicht geschlossen werden: "+err.Error()))
		return
	}
	if !response.Success {
		c.Redirect(http.StatusSeeOther, "/matches?error="+url.QueryEscape(response.Error))
		return
	}

	c.Redirect(http.StatusSeeOther, "/matches?success="+url.QueryEscape(fmt.Sprintf("Match #%d wurde geschlossen.", matchID)))
}

func (app *App) showPlayers(c *gin.Context) {
	ctx, cancel := context.WithTimeout(c.Request.Context(), 10*time.Second)
	defer cancel()

	response, err := app.sendAction(ctx, "player.list", map[string]any{})
	if err != nil {
		c.HTML(http.StatusBadGateway, "players.html", gin.H{
			"error": "Spieler konnten nicht geladen werden: " + err.Error(),
		})
		return
	}
	if !response.Success {
		c.HTML(http.StatusBadGateway, "players.html", gin.H{
			"error": response.Error,
		})
		return
	}

	c.HTML(http.StatusOK, "players.html", gin.H{
		"players": response.Data["players"],
	})
}

func (app *App) showDartboards(c *gin.Context) {
	ctx, cancel := context.WithTimeout(c.Request.Context(), 10*time.Second)
	defer cancel()

	response, err := app.sendAction(ctx, "dartboard.list", map[string]any{})
	if err != nil {
		c.HTML(http.StatusBadGateway, "dartboards.html", gin.H{
			"error": "Dartboards konnten nicht geladen werden: " + err.Error(),
		})
		return
	}
	if !response.Success {
		c.HTML(http.StatusBadGateway, "dartboards.html", gin.H{
			"error": response.Error,
		})
		return
	}

	c.HTML(http.StatusOK, "dartboards.html", gin.H{
		"dartboards": response.Data["dartboards"],
	})
}

func (app *App) createDartboard(c *gin.Context) {
	var form DartboardForm
	if err := c.ShouldBind(&form); err != nil {
		app.showDartboards(c)
		return
	}

	ctx, cancel := context.WithTimeout(c.Request.Context(), 10*time.Second)
	defer cancel()

	response, err := app.sendAction(ctx, "dartboard.create", map[string]any{
		"name":         strings.TrimSpace(form.Name),
		"board_number": form.BoardNumber,
	})
	if err != nil {
		c.HTML(http.StatusBadGateway, "dartboards.html", gin.H{
			"error": "Dartboard konnte nicht angelegt werden: " + err.Error(),
		})
		return
	}
	if !response.Success {
		c.HTML(http.StatusBadRequest, "dartboards.html", gin.H{
			"error": response.Error,
		})
		return
	}

	c.Redirect(http.StatusSeeOther, "/dartboards")
}

func (app *App) showStatistics(c *gin.Context) {
	ctx, cancel := context.WithTimeout(c.Request.Context(), 10*time.Second)
	defer cancel()

	playerResponse, playerErr := app.sendAction(ctx, "player.list", map[string]any{})
	matchResponse, matchErr := app.sendAction(ctx, "match.list", map[string]any{})

	if playerErr != nil || matchErr != nil {
		c.HTML(http.StatusBadGateway, "statistics.html", gin.H{
			"error": "Statistiken konnten nicht geladen werden.",
		})
		return
	}
	if !playerResponse.Success || !matchResponse.Success {
		c.HTML(http.StatusBadGateway, "statistics.html", gin.H{
			"error": "Statistiken konnten nicht geladen werden.",
		})
		return
	}

	players, _ := playerResponse.Data["players"].([]any)
	matches, _ := matchResponse.Data["matches"].([]any)
	c.HTML(http.StatusOK, "statistics.html", gin.H{
		"player_count": len(players),
		"match_count":  len(matches),
	})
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

	c.Redirect(http.StatusSeeOther, "/players")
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

	playerResponse, err := app.sendAction(ctx, "player.list", map[string]any{})
	if err != nil {
		c.HTML(http.StatusBadGateway, "matches.html", gin.H{
			"error": "Spieler konnten nicht geladen werden: " + err.Error(),
		})
		return
	}

	if !playerResponse.Success {
		c.HTML(http.StatusBadGateway, "matches.html", gin.H{
			"error": playerResponse.Error,
		})
		return
	}

	players, ok := playerResponse.Data["players"]
	if !ok {
		c.HTML(http.StatusInternalServerError, "matches.html", gin.H{
			"error": "Die Spielerliste hat ein unerwartetes Format.",
		})
		return
	}

	dartboardResponse, err := app.sendAction(ctx, "dartboard.list", map[string]any{})
	if err != nil {
		c.HTML(http.StatusBadGateway, "matches.html", gin.H{
			"error": "Dartboards konnten nicht geladen werden: " + err.Error(),
		})
		return
	}
	if !dartboardResponse.Success {
		c.HTML(http.StatusBadGateway, "matches.html", gin.H{
			"error": dartboardResponse.Error,
		})
		return
	}
	dartboards, ok := dartboardResponse.Data["dartboards"]
	if !ok {
		c.HTML(http.StatusInternalServerError, "matches.html", gin.H{
			"error": "Die Dartboardliste hat ein unerwartetes Format.",
		})
		return
	}

	c.HTML(http.StatusOK, "matches.html", gin.H{
		"players":    players,
		"dartboards": dartboards,
	})
}

func (app *App) createMatch(c *gin.Context) {
	playerIDs := c.PostFormArray("player_ids")
	dartboardID, err := strconv.ParseInt(c.PostForm("dartboard_id"), 10, 64)
	if err != nil || dartboardID <= 0 {
		c.HTML(http.StatusBadRequest, "matches.html", gin.H{
			"error": "Bitte wähle ein gültiges Dartboard aus.",
		})
		return
	}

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
	setCount, err := strconv.Atoi(c.DefaultPostForm("set_count", "1"))
	if err != nil || setCount < 1 || setCount > 20 {
		c.HTML(http.StatusBadRequest, "matches.html", gin.H{"error": "Ungültige Anzahl Sets."})
		return
	}
	legsPerSet, err := strconv.Atoi(c.DefaultPostForm("legs_per_set", "5"))
	if err != nil || legsPerSet < 1 || legsPerSet > 20 {
		c.HTML(http.StatusBadRequest, "matches.html", gin.H{"error": "Ungültige Anzahl Legs pro Set."})
		return
	}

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

	for _, playerID := range selectedPlayers {
		pin := c.PostForm(fmt.Sprintf("pin_%d", playerID))
		pinHash := ""
		if strings.TrimSpace(pin) != "" {
			hash := sha256.Sum256([]byte(pin))
			pinHash = hex.EncodeToString(hash[:])
		}

		verifyResponse, err := app.sendAction(ctx, "player.verify", map[string]any{
			"player_id": playerID,
			"pin_hash":  pinHash,
		})
		if err != nil || !verifyResponse.Success {
			message := "Die Identität eines ausgewählten Spielers konnte nicht geprüft werden."
			if err != nil {
				message = err.Error()
			} else if verifyResponse.Error != "" {
				message = verifyResponse.Error
			}
			c.HTML(http.StatusUnauthorized, "matches.html", gin.H{
				"error": message,
			})
			return
		}
	}

	// 1. Match erstellen.
	matchResponse, err := app.sendAction(ctx, "match.create", map[string]any{
		"starting_score": startingScore,
		"in_mode":        inMode,
		"out_mode":       outMode,
		"dartboard_id":   dartboardID,
		"set_count":      setCount,
		"legs_per_set":   legsPerSet,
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
		pin := c.PostForm(fmt.Sprintf("pin_%d", playerID))
		pinHash := ""
		if strings.TrimSpace(pin) != "" {
			hash := sha256.Sum256([]byte(pin))
			pinHash = hex.EncodeToString(hash[:])
		}
		participantResponse, err := app.sendAction(ctx, "participant.create", map[string]any{
			"match_id":  matchID,
			"player_id": playerID,
			"pin_hash":  pinHash,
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

	c.Redirect(http.StatusSeeOther, fmt.Sprintf(
		"/matches/%d?success=%s",
		matchID,
		url.QueryEscape(fmt.Sprintf(
			"Match #%d wurde erfolgreich mit %d Spielern gestartet!",
			matchID,
			len(selectedPlayers),
		)),
	))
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
