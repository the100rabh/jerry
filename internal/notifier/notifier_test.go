package notifier

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/smtp"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestTelegramNotifier(t *testing.T) {
	var receivedPayload telegramMessagePayload
	var requestedPath string

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requestedPath = r.URL.Path
		body, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(body, &receivedPayload)

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok": true}`))
	}))
	defer server.Close()

	notifier := NewTelegramNotifier("Telegram", "mock-token", "-10099999")
	notifier.SetAPIBase(server.URL)

	alert := Alert{
		EndpointName: "Payment API",
		URL:          "https://pay.example.com",
		Status:       "DOWN",
		StatusCode:   502,
		Latency:      150 * time.Millisecond,
		Error:        "bad gateway",
		Timestamp:    time.Now().UTC(),
	}

	err := notifier.Send(context.Background(), alert)
	if err != nil {
		t.Fatalf("unexpected error sending telegram notification: %v", err)
	}

	expectedPath := "/botmock-token/sendMessage"
	if requestedPath != expectedPath {
		t.Errorf("expected path %s, got %s", expectedPath, requestedPath)
	}

	if receivedPayload.ChatID != "-10099999" {
		t.Errorf("expected chat_id -10099999, got %s", receivedPayload.ChatID)
	}

	if !strings.Contains(receivedPayload.Text, "Payment API") || !strings.Contains(receivedPayload.Text, "DOWN") {
		t.Errorf("telegram text missing alert details: %s", receivedPayload.Text)
	}
}

func TestTelegramNotifierEscapesHTML(t *testing.T) {
	var receivedPayload telegramMessagePayload

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(body, &receivedPayload)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"ok": true}`))
	}))
	defer server.Close()

	notifier := NewTelegramNotifier("Telegram", "mock-token", "1")
	notifier.SetAPIBase(server.URL)

	alert := Alert{
		EndpointName: `api_<prod>`,
		URL:          "https://example.com/health?a=1&b=2",
		Status:       "DOWN",
		StatusCode:   500,
		Latency:      10 * time.Millisecond,
		Error:        `bad & worse <script>`,
		Timestamp:    time.Now().UTC(),
	}

	if err := notifier.Send(context.Background(), alert); err != nil {
		t.Fatalf("unexpected error sending telegram notification: %v", err)
	}

	if receivedPayload.ParseMode != "HTML" {
		t.Errorf("expected HTML parse mode, got %q", receivedPayload.ParseMode)
	}
	if !strings.Contains(receivedPayload.Text, "api_&lt;prod&gt;") {
		t.Errorf("expected endpoint name to be HTML-escaped, got: %s", receivedPayload.Text)
	}
	if !strings.Contains(receivedPayload.Text, "bad &amp; worse") {
		t.Errorf("expected error text to be HTML-escaped, got: %s", receivedPayload.Text)
	}
	if strings.Contains(receivedPayload.Text, "<script>") {
		t.Errorf("expected raw HTML from alert data to be escaped, got: %s", receivedPayload.Text)
	}
}

func TestTelegramNotifierRedactsToken(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	apiBase := server.URL
	server.Close()

	const token = "123456:secret-bot-token"
	notifier := NewTelegramNotifier("Telegram", token, "1")
	notifier.SetAPIBase(apiBase)

	err := notifier.Send(context.Background(), Alert{
		EndpointName: "Test",
		Timestamp:    time.Now().UTC(),
	})
	if err == nil {
		t.Fatal("expected send to fail against a closed server")
	}
	if strings.Contains(err.Error(), token) {
		t.Fatalf("telegram error leaked the bot token: %v", err)
	}
	if !strings.Contains(err.Error(), "[REDACTED]") {
		t.Errorf("expected redaction marker in error, got: %v", err)
	}
}

func TestWebhookNotifier(t *testing.T) {
	var receivedHeaders http.Header
	var receivedBody webhookPayload

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		receivedHeaders = r.Header
		body, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(body, &receivedBody)

		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	headers := map[string]string{
		"Authorization": "Bearer secret-token-123",
		"X-Custom-Env":  "production",
	}

	webhook := NewWebhookNotifier("RestAPI", server.URL, "POST", headers)

	alert := Alert{
		EndpointName: "Database Service",
		URL:          "http://db.internal:5432",
		Status:       "DOWN",
		StatusCode:   500,
		Latency:      80 * time.Millisecond,
		Error:        "connection refused",
		Timestamp:    time.Now().UTC(),
	}

	err := webhook.Send(context.Background(), alert)
	if err != nil {
		t.Fatalf("unexpected error sending webhook: %v", err)
	}

	if receivedHeaders.Get("Authorization") != "Bearer secret-token-123" {
		t.Errorf("missing or incorrect Authorization header: %v", receivedHeaders.Get("Authorization"))
	}
	if receivedHeaders.Get("X-Custom-Env") != "production" {
		t.Errorf("missing or incorrect custom header: %v", receivedHeaders.Get("X-Custom-Env"))
	}

	if receivedBody.Endpoint != "Database Service" || receivedBody.Status != "DOWN" || receivedBody.StatusCode != 500 {
		t.Errorf("unexpected webhook body: %+v", receivedBody)
	}
}

func TestSMTPNotifier(t *testing.T) {
	var capturedAddr string
	var capturedFrom string
	var capturedTo []string
	var capturedMsg string

	notifier := NewSMTPNotifier(
		"Email",
		"smtp.example.com",
		587,
		"user",
		"pass",
		"alerts@test.com",
		[]string{"oncall@test.com", "devops@test.com"},
	)

	notifier.SetSendMailFunc(func(ctx context.Context, addr string, auth smtp.Auth, from string, to []string, msg []byte) error {
		capturedAddr = addr
		capturedFrom = from
		capturedTo = to
		capturedMsg = string(msg)
		return nil
	})

	alert := Alert{
		EndpointName: "Auth Service",
		URL:          "https://auth.test.com",
		Status:       "DOWN",
		StatusCode:   503,
		Latency:      200 * time.Millisecond,
		Error:        "service unavailable",
		Timestamp:    time.Now().UTC(),
	}

	err := notifier.Send(context.Background(), alert)
	if err != nil {
		t.Fatalf("unexpected error sending email: %v", err)
	}

	if capturedAddr != "smtp.example.com:587" {
		t.Errorf("expected addr smtp.example.com:587, got %s", capturedAddr)
	}
	if capturedFrom != "alerts@test.com" {
		t.Errorf("expected from alerts@test.com, got %s", capturedFrom)
	}
	if len(capturedTo) != 2 || capturedTo[0] != "oncall@test.com" {
		t.Errorf("expected recipients, got %v", capturedTo)
	}
	if !strings.Contains(capturedMsg, "Subject: [ALERT] Auth Service is DOWN") {
		t.Errorf("missing expected subject in email message:\n%s", capturedMsg)
	}
}

type mockNotifier struct {
	name      string
	callCount atomic.Int32
	fail      bool
}

func (m *mockNotifier) Name() string { return m.name }
func (m *mockNotifier) Send(ctx context.Context, alert Alert) error {
	m.callCount.Add(1)
	if m.fail {
		return http.ErrHandlerTimeout
	}
	return nil
}

func TestRouterDispatch(t *testing.T) {
	router := NewRouter()

	m1 := &mockNotifier{name: "Telegram"}
	m2 := &mockNotifier{name: "Email"}
	m3 := &mockNotifier{name: "RestAPI", fail: true}

	router.Register(m1)
	router.Register(m2)
	router.Register(m3)

	alert := Alert{
		EndpointName: "Core API",
		Status:       "DOWN",
	}

	// Dispatch to Telegram and Email (both succeed)
	results := router.Dispatch(context.Background(), []string{"Telegram", "Email"}, alert)
	if len(results) != 2 {
		t.Fatalf("expected 2 results, got %d: %v", len(results), results)
	}
	for _, result := range results {
		if result.Err != nil {
			t.Errorf("unexpected dispatch error for %s: %v", result.Channel, result.Err)
		}
	}
	if m1.callCount.Load() != 1 || m2.callCount.Load() != 1 {
		t.Errorf("expected both notifiers to be called once")
	}

	// Dispatch to failing channel and non-existent channel
	results = router.Dispatch(context.Background(), []string{"RestAPI", "Slack"}, alert)
	if len(results) != 2 {
		t.Fatalf("expected 2 results, got %d: %v", len(results), results)
	}
	failed := make(map[string]bool)
	for _, result := range results {
		if result.Err != nil {
			failed[result.Channel] = true
		}
	}
	if !failed["RestAPI"] || !failed["Slack"] {
		t.Errorf("expected failures for RestAPI and Slack, got %+v", results)
	}
}

func TestSMTPNotifierSanitizesHeaders(t *testing.T) {
	var capturedMsg string

	notifier := NewSMTPNotifier("Email", "smtp.example.com", 587, "", "", "alerts@example.com", []string{"oncall@example.com"})
	notifier.SetSendMailFunc(func(ctx context.Context, addr string, auth smtp.Auth, from string, to []string, msg []byte) error {
		capturedMsg = string(msg)
		return nil
	})

	err := notifier.Send(context.Background(), Alert{
		EndpointName: "API\r\nBcc: attacker@example.com",
		Status:       "DOWN",
		Timestamp:    time.Now().UTC(),
	})
	if err != nil {
		t.Fatalf("unexpected send error: %v", err)
	}

	headerSection, _, _ := strings.Cut(capturedMsg, "\r\n\r\n")
	if strings.Contains(headerSection, "\r\nBcc:") {
		t.Fatalf("alert data injected an SMTP header:\n%s", capturedMsg)
	}
	if !strings.Contains(capturedMsg, "Subject: [ALERT] API  Bcc: attacker@example.com is DOWN") {
		t.Errorf("expected sanitized subject header, got:\n%s", capturedMsg)
	}
}

func TestSMTPNotifierHonorsContext(t *testing.T) {
	notifier := NewSMTPNotifier("Email", "smtp.example.com", 587, "", "", "alerts@example.com", []string{"oncall@example.com"})
	notifier.SetSendMailFunc(func(ctx context.Context, addr string, auth smtp.Auth, from string, to []string, msg []byte) error {
		<-ctx.Done()
		return ctx.Err()
	})

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	err := notifier.Send(ctx, Alert{
		EndpointName: "API",
		Status:       "DOWN",
		Timestamp:    time.Now().UTC(),
	})
	if err == nil {
		t.Fatal("expected send to fail after context timeout")
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("expected deadline exceeded error, got %v", err)
	}
}

func TestSendMailRequiresStartTLS(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to listen: %v", err)
	}
	defer listener.Close()

	go func() {
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		defer conn.Close()

		reader := bufio.NewReader(conn)
		_, _ = conn.Write([]byte("220 test ESMTP\r\n"))
		for {
			line, err := reader.ReadString('\n')
			if err != nil {
				return
			}
			command := strings.ToUpper(strings.TrimSpace(line))
			switch {
			case strings.HasPrefix(command, "EHLO"):
				_, _ = conn.Write([]byte("250-test\r\n250 OK\r\n"))
			case command == "QUIT":
				_, _ = conn.Write([]byte("221 bye\r\n"))
				return
			default:
				_, _ = conn.Write([]byte("250 OK\r\n"))
			}
		}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	err = sendMailWithTLSMode(
		ctx,
		listener.Addr().String(),
		nil,
		"alerts@example.com",
		[]string{"oncall@example.com"},
		[]byte("Subject: test\r\n\r\nbody"),
		SMTPTLSStartTLS,
	)
	if err == nil {
		t.Fatal("expected plaintext SMTP server to be rejected")
	}
	if !strings.Contains(err.Error(), "STARTTLS") {
		t.Errorf("expected STARTTLS error, got %v", err)
	}
}

func TestSMTPNotifierImplicitTLSMode(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to listen: %v", err)
	}
	defer listener.Close()

	go func() {
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		// A plaintext SMTP banner cannot be parsed as a TLS record.
		_, _ = conn.Write([]byte("220 plaintext ESMTP\r\n"))
		time.Sleep(200 * time.Millisecond)
	}()

	tcpAddr := listener.Addr().(*net.TCPAddr)
	notifier := NewSMTPNotifier("Email", "127.0.0.1", tcpAddr.Port, "", "", "alerts@example.com", []string{"oncall@example.com"})
	notifier.SetTLSMode(SMTPTLSImplicit)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	err = notifier.Send(ctx, Alert{
		EndpointName: "API",
		Status:       "DOWN",
		Timestamp:    time.Now().UTC(),
	})
	if err == nil {
		t.Fatal("expected implicit TLS handshake to fail against a plaintext server")
	}
	if !strings.Contains(err.Error(), "implicit tls handshake") {
		t.Errorf("expected implicit TLS handshake error, got %v", err)
	}
}
