package poller

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

func TestCheckWithRetrySuccess(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("OK"))
	}))
	defer server.Close()

	ctx := context.Background()
	result := CheckWithRetry(ctx, "TestServer", server.URL, 2*time.Second, http.StatusOK, 2, 10*time.Millisecond)

	if !result.IsHealthy {
		t.Fatalf("expected healthy result, got error: %v", result.Error)
	}
	if result.StatusCode != http.StatusOK {
		t.Errorf("expected status 200, got %d", result.StatusCode)
	}
	if result.Latency <= 0 {
		t.Errorf("expected positive latency, got %v", result.Latency)
	}
}

func TestCheckWithRetryFlakyServiceRecovers(t *testing.T) {
	var attempts atomic.Int32

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		count := attempts.Add(1)
		if count <= 2 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	ctx := context.Background()
	// Initial delay small for fast unit tests
	result := CheckWithRetry(ctx, "FlakyServer", server.URL, 2*time.Second, http.StatusOK, 3, 5*time.Millisecond)

	if !result.IsHealthy {
		t.Fatalf("expected endpoint to recover on attempt 3, got error: %v", result.Error)
	}
	if attempts.Load() != 3 {
		t.Errorf("expected exactly 3 attempts, got %d", attempts.Load())
	}
}

func TestCheckWithRetryExhaustsMaxRetries(t *testing.T) {
	var attempts atomic.Int32

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		attempts.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer server.Close()

	ctx := context.Background()
	maxRetries := 2
	result := CheckWithRetry(ctx, "DownServer", server.URL, 2*time.Second, http.StatusOK, maxRetries, 5*time.Millisecond)

	if result.IsHealthy {
		t.Fatalf("expected endpoint check to fail, got healthy")
	}
	// Initial try + maxRetries = 1 + 2 = 3 attempts total
	if attempts.Load() != int32(maxRetries+1) {
		t.Errorf("expected %d attempts, got %d", maxRetries+1, attempts.Load())
	}
	if result.StatusCode != http.StatusInternalServerError {
		t.Errorf("expected status code 500, got %d", result.StatusCode)
	}
}

func TestCheckWithRetryContextCanceled(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer server.Close()

	ctx, cancel := context.WithCancel(context.Background())
	// Cancel immediately after start
	go func() {
		time.Sleep(10 * time.Millisecond)
		cancel()
	}()

	result := CheckWithRetry(ctx, "CanceledServer", server.URL, 2*time.Second, http.StatusOK, 5, 500*time.Millisecond)

	if result.IsHealthy {
		t.Errorf("expected unhealthy due to cancellation")
	}
	if result.Error == nil {
		t.Errorf("expected non-nil context error")
	}
}
