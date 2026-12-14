package metrics

import (
	"errors"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestHandlerRendersMetrics(t *testing.T) {
	registry := New()
	registry.RecordCheck("api", true, time.Unix(100, 0))
	registry.RecordCheck("api", false, time.Unix(200, 0))
	registry.RecordCheck("weird\"endpoint\n", false, time.Unix(300, 0))
	registry.RecordAlert("Telegram", "DOWN", nil)
	registry.RecordAlert("Telegram", "DOWN", errors.New("boom"))
	registry.SetPendingDeliveries("api", 1)

	request := httptest.NewRequest("GET", "/metrics", nil)
	recorder := httptest.NewRecorder()
	registry.Handler().ServeHTTP(recorder, request)

	if recorder.Code != 200 {
		t.Fatalf("expected 200, got %d", recorder.Code)
	}
	if got := recorder.Header().Get("Content-Type"); !strings.HasPrefix(got, "text/plain") {
		t.Errorf("unexpected content type %q", got)
	}

	body := recorder.Body.String()
	expected := []string{
		`jerry_checks_total{endpoint="api",result="healthy"} 1`,
		`jerry_checks_total{endpoint="api",result="failed"} 1`,
		`jerry_endpoint_healthy{endpoint="api"} 0`,
		`jerry_endpoint_last_check_timestamp_seconds{endpoint="api"} 200.000`,
		`jerry_pending_deliveries{endpoint="api"} 1`,
		`jerry_alerts_delivered_total{channel="Telegram",status="DOWN"} 1`,
		`jerry_alerts_failed_total{channel="Telegram",status="DOWN"} 1`,
		`jerry_checks_total{endpoint="weird\"endpoint\n",result="failed"} 1`,
	}
	for _, line := range expected {
		if !strings.Contains(body, line) {
			t.Errorf("expected metrics output to contain %q, got:\n%s", line, body)
		}
	}
}

func TestEscapeLabel(t *testing.T) {
	input := "a\\b\"c\nd"
	got := escapeLabel(input)
	want := `a\\b\"c\nd`
	if got != want {
		t.Errorf("expected %q, got %q", want, got)
	}
}
