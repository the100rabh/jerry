package poller

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"health-monitor/internal/config"
	"health-monitor/internal/notifier"
	"health-monitor/internal/storage"
)

func intPtr(value int) *int {
	return &value
}

type recordingNotifier struct {
	name   string
	fail   atomic.Bool
	mu     sync.Mutex
	alerts []notifier.Alert
	count  atomic.Int32
}

func (r *recordingNotifier) Name() string { return r.name }

func (r *recordingNotifier) Send(ctx context.Context, alert notifier.Alert) error {
	r.count.Add(1)
	r.mu.Lock()
	r.alerts = append(r.alerts, alert)
	r.mu.Unlock()
	if r.fail.Load() {
		return errors.New("mock delivery failure")
	}
	return nil
}

func (r *recordingNotifier) snapshot() []notifier.Alert {
	r.mu.Lock()
	defer r.mu.Unlock()
	result := make([]notifier.Alert, len(r.alerts))
	copy(result, r.alerts)
	return result
}

func TestEnginePausesChecksWhenInternetUnavailable(t *testing.T) {
	var endpointRequests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		endpointRequests.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer server.Close()

	var otherEndpointRequests atomic.Int32
	otherServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		otherEndpointRequests.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer otherServer.Close()

	tmpDir := t.TempDir()
	db, err := storage.NewDB(filepath.Join(tmpDir, "network_test.db"))
	if err != nil {
		t.Fatalf("failed to create db: %v", err)
	}
	defer db.Close()

	recNotifier := &recordingNotifier{name: "TestChannel"}
	router := notifier.NewRouter()
	router.Register(recNotifier)

	endpoint := config.EndpointConfig{
		Name:           "Failing Endpoint",
		URL:            server.URL,
		Timeout:        "1s",
		ExpectedStatus: http.StatusOK,
		AlertChannels:  []config.EndpointAlertChannel{{Name: "TestChannel"}},
	}
	otherEndpoint := config.EndpointConfig{
		Name:           "Paused Endpoint",
		URL:            otherServer.URL,
		Timeout:        "1s",
		ExpectedStatus: http.StatusOK,
	}
	cfg := &config.Config{
		AlertChannels: []config.AlertChannelConfig{{Name: "TestChannel"}},
		Defaults: config.DefaultsConfig{
			RetryInitialDelay: "1ms",
			MaxRetries:        intPtr(0),
			AlertCooldown:     "1h",
		},
	}

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	engine := NewEngine(cfg, db, router, logger)
	engine.networkRetryInterval = time.Hour
	engine.networkAvailable = func(context.Context, time.Duration) bool { return false }

	ctx, cancel := context.WithCancel(context.Background())
	defer func() {
		cancel()
		engine.networkWG.Wait()
	}()

	engine.processCheck(ctx, endpoint)
	engine.processCheck(ctx, otherEndpoint)

	if endpointRequests.Load() != 1 {
		t.Errorf("expected failing endpoint to be checked once, got %d requests", endpointRequests.Load())
	}
	if otherEndpointRequests.Load() != 0 {
		t.Errorf("expected other endpoint checks to be paused, got %d requests", otherEndpointRequests.Load())
	}
	if recNotifier.count.Load() != 0 {
		t.Errorf("expected no alert while internet is unavailable, got %d", recNotifier.count.Load())
	}
	state, err := db.GetState(endpoint.Name)
	if err != nil {
		t.Fatalf("failed to get endpoint state: %v", err)
	}
	if state != nil {
		t.Errorf("expected endpoint state to remain unchanged, got %+v", state)
	}
}

func TestEngineRetriesNetworkAvailabilityEveryMinute(t *testing.T) {
	var endpointRequests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		endpointRequests.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer server.Close()

	tmpDir := t.TempDir()
	db, err := storage.NewDB(filepath.Join(tmpDir, "network_retry_test.db"))
	if err != nil {
		t.Fatalf("failed to create db: %v", err)
	}
	defer db.Close()

	endpoint := config.EndpointConfig{
		Name:           "Network Retry",
		URL:            server.URL,
		Timeout:        "1s",
		ExpectedStatus: http.StatusOK,
	}
	cfg := &config.Config{
		Defaults: config.DefaultsConfig{
			RetryInitialDelay: "1ms",
			MaxRetries:        intPtr(0),
			AlertCooldown:     "1h",
		},
	}

	var networkProbes atomic.Int32
	recovered := make(chan struct{})
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	engine := NewEngine(cfg, db, notifier.NewRouter(), logger)
	if engine.networkRetryInterval != time.Minute {
		t.Fatalf("expected network retry interval to be 1m, got %v", engine.networkRetryInterval)
	}
	engine.networkRetryInterval = 10 * time.Millisecond
	engine.networkAvailable = func(context.Context, time.Duration) bool {
		if networkProbes.Add(1) == 1 {
			return false
		}
		select {
		case <-recovered:
		default:
			close(recovered)
		}
		return true
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer func() {
		cancel()
		engine.networkWG.Wait()
	}()

	engine.processCheck(ctx, endpoint)
	if networkProbes.Load() != 1 {
		t.Fatalf("expected initial network probe after endpoint failure, got %d", networkProbes.Load())
	}

	select {
	case <-recovered:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for network recovery")
	}

	if endpointRequests.Load() != 1 {
		t.Errorf("expected endpoint checks to remain paused during outage, got %d requests", endpointRequests.Load())
	}
	if engine.networkOutage.Load() {
		t.Error("expected network outage to clear after recovery")
	}
}

func TestEngineChecksNetworkOnlyAfterEndpointFailure(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	tmpDir := t.TempDir()
	db, err := storage.NewDB(filepath.Join(tmpDir, "network_success_test.db"))
	if err != nil {
		t.Fatalf("failed to create db: %v", err)
	}
	defer db.Close()

	endpoint := config.EndpointConfig{
		Name:           "Healthy Endpoint",
		URL:            server.URL,
		Timeout:        "1s",
		ExpectedStatus: http.StatusOK,
	}
	cfg := &config.Config{
		Defaults: config.DefaultsConfig{
			RetryInitialDelay: "1ms",
			MaxRetries:        intPtr(0),
			AlertCooldown:     "1h",
		},
	}

	var networkProbes atomic.Int32
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	engine := NewEngine(cfg, db, notifier.NewRouter(), logger)
	engine.networkAvailable = func(context.Context, time.Duration) bool {
		networkProbes.Add(1)
		return true
	}

	engine.processCheck(context.Background(), endpoint)

	if networkProbes.Load() != 0 {
		t.Errorf("expected no network probe for a healthy endpoint, got %d", networkProbes.Load())
	}
}

func TestEngineDispatchesDownAndResolved(t *testing.T) {
	var healthy atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if healthy.Load() {
			w.WriteHeader(http.StatusOK)
			return
		}
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer server.Close()

	tmpDir := t.TempDir()
	db, err := storage.NewDB(filepath.Join(tmpDir, "engine_test.db"))
	if err != nil {
		t.Fatalf("failed to create db: %v", err)
	}
	defer db.Close()

	recNotifier := &recordingNotifier{name: "TestChannel"}
	router := notifier.NewRouter()
	router.Register(recNotifier)

	endpoint := config.EndpointConfig{
		Name:           "Flapping Service",
		URL:            server.URL,
		Interval:       "1h",
		Timeout:        "1s",
		ExpectedStatus: http.StatusOK,
		AlertChannels:  []config.EndpointAlertChannel{{Name: "TestChannel"}},
	}
	cfg := &config.Config{
		Server:        config.ServerConfig{DBPath: filepath.Join(tmpDir, "engine_test.db"), LogLevel: "debug"},
		AlertChannels: []config.AlertChannelConfig{{Name: "TestChannel"}},
		Defaults: config.DefaultsConfig{
			RetryInitialDelay: "1ms",
			MaxRetries:        intPtr(0),
			AlertCooldown:     "1h",
		},
		Endpoints: []config.EndpointConfig{endpoint},
	}

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	engine := NewEngine(cfg, db, router, logger)
	engine.networkAvailable = func(context.Context, time.Duration) bool { return true }

	// First check fails -> DOWN notification.
	engine.processCheck(context.Background(), endpoint)

	// Recovery -> RESOLVED notification.
	healthy.Store(true)
	engine.processCheck(context.Background(), endpoint)

	// Subsequent healthy check -> no duplicate notification.
	engine.processCheck(context.Background(), endpoint)

	alerts := recNotifier.snapshot()
	if len(alerts) != 2 {
		t.Fatalf("expected 2 notifications (DOWN, RESOLVED), got %d: %+v", len(alerts), alerts)
	}
	if alerts[0].Status != "DOWN" {
		t.Errorf("expected first notification DOWN, got %q", alerts[0].Status)
	}
	if alerts[1].Status != "RESOLVED" {
		t.Errorf("expected second notification RESOLVED, got %q", alerts[1].Status)
	}
}

func TestEngineRetriesOnlyFailedChannels(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer server.Close()

	tmpDir := t.TempDir()
	db, err := storage.NewDB(filepath.Join(tmpDir, "engine_test.db"))
	if err != nil {
		t.Fatalf("failed to create db: %v", err)
	}
	defer db.Close()

	healthyChannel := &recordingNotifier{name: "HealthyChannel"}
	failingChannel := &recordingNotifier{name: "FailingChannel"}
	failingChannel.fail.Store(true)

	router := notifier.NewRouter()
	router.Register(healthyChannel)
	router.Register(failingChannel)

	endpoint := config.EndpointConfig{
		Name:           "Partial Delivery Service",
		URL:            server.URL,
		Interval:       "1h",
		Timeout:        "1s",
		ExpectedStatus: http.StatusOK,
		AlertChannels: []config.EndpointAlertChannel{
			{Name: "HealthyChannel"},
			{Name: "FailingChannel"},
		},
	}
	cfg := &config.Config{
		Server:        config.ServerConfig{DBPath: filepath.Join(tmpDir, "engine_test.db"), LogLevel: "debug"},
		AlertChannels: []config.AlertChannelConfig{{Name: "HealthyChannel"}, {Name: "FailingChannel"}},
		Defaults: config.DefaultsConfig{
			RetryInitialDelay: "1ms",
			MaxRetries:        intPtr(0),
			AlertCooldown:     "1h",
		},
		Endpoints: []config.EndpointConfig{endpoint},
	}

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	engine := NewEngine(cfg, db, router, logger)
	engine.networkAvailable = func(context.Context, time.Duration) bool { return true }

	engine.processCheck(context.Background(), endpoint)
	if healthyChannel.count.Load() != 1 || failingChannel.count.Load() != 1 {
		t.Fatalf("expected both channels on first attempt, got healthy=%d failing=%d",
			healthyChannel.count.Load(), failingChannel.count.Load())
	}

	// The next check within the cooldown must retry only the failed channel.
	engine.processCheck(context.Background(), endpoint)
	if healthyChannel.count.Load() != 1 {
		t.Errorf("expected healthy channel not to be retried, got %d calls", healthyChannel.count.Load())
	}
	if failingChannel.count.Load() != 2 {
		t.Errorf("expected failing channel to be retried once, got %d calls", failingChannel.count.Load())
	}

	// Once the failing channel recovers, no further deliveries are due.
	failingChannel.fail.Store(false)
	engine.processCheck(context.Background(), endpoint)
	engine.processCheck(context.Background(), endpoint)

	if healthyChannel.count.Load() != 1 {
		t.Errorf("expected healthy channel to remain at one call, got %d", healthyChannel.count.Load())
	}
	if failingChannel.count.Load() != 3 {
		t.Errorf("expected failing channel to succeed on its third call, got %d", failingChannel.count.Load())
	}

	channelState, err := db.GetChannelState(endpoint.Name, "FailingChannel")
	if err != nil {
		t.Fatalf("failed to get channel state: %v", err)
	}
	if channelState == nil || channelState.LastStatus != "DOWN" || channelState.PendingStatus != "" {
		t.Errorf("expected FailingChannel to be delivered, got %+v", channelState)
	}

	recorder := httptest.NewRecorder()
	engine.Metrics().Handler().ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	metricsOutput := recorder.Body.String()
	for _, expected := range []string{
		`jerry_checks_total{endpoint="Partial Delivery Service",result="failed"} 4`,
		`jerry_alerts_delivered_total{channel="HealthyChannel",status="DOWN"} 1`,
		`jerry_alerts_delivered_total{channel="FailingChannel",status="DOWN"} 1`,
		`jerry_alerts_failed_total{channel="FailingChannel",status="DOWN"} 2`,
		`jerry_pending_deliveries{endpoint="Partial Delivery Service"} 0`,
	} {
		if !strings.Contains(metricsOutput, expected) {
			t.Errorf("expected metrics output to contain %q, got:\n%s", expected, metricsOutput)
		}
	}
}

func TestEngineLifecycleAndAlerting(t *testing.T) {
	var requestCount atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requestCount.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer server.Close()

	tmpDir := t.TempDir()
	db, err := storage.NewDB(filepath.Join(tmpDir, "engine_test.db"))
	if err != nil {
		t.Fatalf("failed to create db: %v", err)
	}
	defer db.Close()

	recNotifier := &recordingNotifier{name: "TestChannel"}
	router := notifier.NewRouter()
	router.Register(recNotifier)

	cfg := &config.Config{
		Server: config.ServerConfig{
			DBPath:   filepath.Join(tmpDir, "engine_test.db"),
			LogLevel: "debug",
		},
		AlertChannels: []config.AlertChannelConfig{
			{Name: "TestChannel"},
		},
		Defaults: config.DefaultsConfig{
			RetryInitialDelay: "10ms",
			MaxRetries:        intPtr(1),
			AlertCooldown:     "10m",
		},
		Endpoints: []config.EndpointConfig{
			{
				Name:           "Failing Service",
				URL:            server.URL,
				Interval:       "50ms",
				Timeout:        "1s",
				ExpectedStatus: 200,
				AlertChannels: []config.EndpointAlertChannel{
					{Name: "TestChannel"},
				},
			},
		},
	}

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	engine := NewEngine(cfg, db, router, logger)
	engine.networkAvailable = func(context.Context, time.Duration) bool { return true }

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()

	err = engine.Start(ctx)
	if err != nil {
		t.Fatalf("unexpected engine start error: %v", err)
	}

	if requestCount.Load() == 0 {
		t.Errorf("expected requests to have been received by the mock server")
	}

	// Should have triggered an alert
	if recNotifier.count.Load() == 0 {
		t.Errorf("expected alert to be dispatched to notifier")
	}

	// DB state should reflect unhealthy
	state, err := db.GetState("Failing Service")
	if err != nil {
		t.Fatalf("failed to get state: %v", err)
	}
	if state == nil || state.IsHealthy {
		t.Errorf("expected state to be unhealthy, got: %+v", state)
	}
}
