package notifier

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

// WebhookNotifier dispatches alerts to generic REST webhooks.
type WebhookNotifier struct {
	name     string
	endpoint string
	method   string
	headers  map[string]string
	client   *http.Client
}

type webhookPayload struct {
	Event      string    `json:"event"`
	Endpoint   string    `json:"endpoint"`
	URL        string    `json:"url"`
	Status     string    `json:"status"`
	StatusCode int       `json:"status_code"`
	LatencyMs  int64     `json:"latency_ms"`
	Error      string    `json:"error"`
	Timestamp  time.Time `json:"timestamp"`
}

// NewWebhookNotifier creates a new WebhookNotifier instance.
func NewWebhookNotifier(name, endpoint, method string, headers map[string]string) *WebhookNotifier {
	if strings.TrimSpace(method) == "" {
		method = http.MethodPost
	}
	return &WebhookNotifier{
		name:     name,
		endpoint: endpoint,
		method:   strings.ToUpper(method),
		headers:  headers,
		client:   &http.Client{Timeout: 10 * time.Second},
	}
}

// Name returns the channel name.
func (w *WebhookNotifier) Name() string {
	return w.name
}

// Send dispatches an alert payload to the webhook endpoint.
func (w *WebhookNotifier) Send(ctx context.Context, alert Alert) error {
	payload := webhookPayload{
		Event:      "health_alert",
		Endpoint:   alert.EndpointName,
		URL:        alert.URL,
		Status:     alert.Status,
		StatusCode: alert.StatusCode,
		LatencyMs:  alert.Latency.Milliseconds(),
		Error:      alert.Error,
		Timestamp:  alert.Timestamp,
	}

	body, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("marshaling webhook payload: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, w.method, w.endpoint, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("creating webhook request: %w", err)
	}

	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", "Jerry-Health-Monitor/1.0")

	// Apply custom headers from config
	for k, v := range w.headers {
		req.Header.Set(k, v)
	}

	resp, err := w.client.Do(req)
	if err != nil {
		return fmt.Errorf("dispatching webhook request: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		respBytes, _ := io.ReadAll(io.LimitReader(resp.Body, 64*1024))
		return fmt.Errorf("webhook returned non-2xx status code %d: %s", resp.StatusCode, string(respBytes))
	}

	// Drain a bounded amount so the connection can be reused.
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64*1024))
	return nil
}
