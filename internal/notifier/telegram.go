package notifier

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"html"
	"io"
	"net/http"
	"strings"
	"time"
)

// TelegramNotifier sends alerts via the Telegram Bot API.
type TelegramNotifier struct {
	name     string
	botToken string
	chatID   string
	client   *http.Client
	apiBase  string // Allows overriding in tests
}

type telegramMessagePayload struct {
	ChatID    string `json:"chat_id"`
	Text      string `json:"text"`
	ParseMode string `json:"parse_mode,omitempty"`
}

type telegramResponse struct {
	OK          bool   `json:"ok"`
	Description string `json:"description,omitempty"`
}

// NewTelegramNotifier creates a new TelegramNotifier instance.
func NewTelegramNotifier(name, botToken, chatID string) *TelegramNotifier {
	return &TelegramNotifier{
		name:     name,
		botToken: botToken,
		chatID:   chatID,
		client:   &http.Client{Timeout: 10 * time.Second},
		apiBase:  "https://api.telegram.org",
	}
}

// Name returns the channel name.
func (t *TelegramNotifier) Name() string {
	return t.name
}

// SetAPIBase allows overriding the Telegram API base URL (useful for mocking).
func (t *TelegramNotifier) SetAPIBase(url string) {
	t.apiBase = url
}

// safeError removes the bot token from an error before it is logged or
// returned. net/http includes the full request URL, including the token, in
// *url.Error values.
func (t *TelegramNotifier) safeError(action string, err error) error {
	if err == nil {
		return nil
	}
	msg := err.Error()
	if t.botToken != "" {
		msg = strings.ReplaceAll(msg, t.botToken, "[REDACTED]")
	}
	return fmt.Errorf("%s: %s", action, msg)
}

// Send dispatches an alert message to the configured Telegram chat.
func (t *TelegramNotifier) Send(ctx context.Context, alert Alert) error {
	statusEmoji := "🚨"
	if alert.Status == "RESOLVED" || alert.Status == "UP" {
		statusEmoji = "✅"
	}

	// Telegram HTML mode is used because dynamic values (endpoint names,
	// error strings, URLs) are escaped explicitly. Legacy Markdown could be
	// broken by characters such as _, *, [, or ` in those values.
	text := fmt.Sprintf(
		"%s <b>Health Alert: Endpoint %s</b>\n\n"+
			"<b>Target:</b> <code>%s</code>\n"+
			"<b>URL:</b> %s\n"+
			"<b>Status Code:</b> %d\n"+
			"<b>Latency:</b> %s\n"+
			"<b>Error:</b> <code>%s</code>\n"+
			"<b>Timestamp:</b> <code>%s</code>",
		statusEmoji,
		html.EscapeString(alert.Status),
		html.EscapeString(alert.EndpointName),
		html.EscapeString(alert.URL),
		alert.StatusCode,
		alert.Latency.Round(time.Millisecond).String(),
		html.EscapeString(alert.Error),
		alert.Timestamp.Format(time.RFC3339),
	)

	payload := telegramMessagePayload{
		ChatID:    t.chatID,
		Text:      text,
		ParseMode: "HTML",
	}

	body, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("marshaling telegram payload: %w", err)
	}

	apiURL := fmt.Sprintf("%s/bot%s/sendMessage", t.apiBase, t.botToken)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, apiURL, bytes.NewReader(body))
	if err != nil {
		return t.safeError("creating telegram request", err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := t.client.Do(req)
	if err != nil {
		return t.safeError("calling telegram api", err)
	}
	defer resp.Body.Close()

	respBytes, _ := io.ReadAll(io.LimitReader(resp.Body, 64*1024))

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("telegram api error: status %d, body: %s", resp.StatusCode, string(respBytes))
	}

	var tgResp telegramResponse
	if err := json.Unmarshal(respBytes, &tgResp); err == nil && !tgResp.OK {
		return fmt.Errorf("telegram returned not ok: %s", tgResp.Description)
	}

	return nil
}
