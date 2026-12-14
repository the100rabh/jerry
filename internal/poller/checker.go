package poller

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strconv"
	"time"
)

// CheckResult represents the outcome of probing an endpoint.
type CheckResult struct {
	EndpointName string
	URL          string
	IsHealthy    bool
	StatusCode   int
	Latency      time.Duration
	Error        error
}

const networkAvailabilityURL = "https://google.com"

// IsNetworkAvailable checks Google first so callers can avoid misleading
// endpoint failures when the machine has no Internet connectivity.
func IsNetworkAvailable(ctx context.Context, timeout time.Duration) bool {
	if timeout <= 0 {
		timeout = 10 * time.Second
	}

	checkCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	res, err := executeCheck(checkCtx, networkAvailabilityURL, timeout)
	return err == nil && res.StatusCode >= 200 && res.StatusCode < 400
}

// CheckWithRetry performs health checks with jittered exponential backoff retries.
func CheckWithRetry(ctx context.Context, name, url string, timeout time.Duration, expectedStatus, maxRetries int, initialDelay time.Duration) CheckResult {
	var lastErr error
	var statusCode int
	var latency time.Duration

	if initialDelay <= 0 {
		initialDelay = time.Minute
	}

	for attempt := 1; attempt <= maxRetries+1; attempt++ {
		attemptCtx, cancel := context.WithTimeout(ctx, timeout)
		res, err := executeCheck(attemptCtx, url, timeout)
		cancel()

		if err == nil && res.StatusCode == expectedStatus {
			return CheckResult{
				EndpointName: name,
				URL:          url,
				IsHealthy:    true,
				StatusCode:   res.StatusCode,
				Latency:      res.Latency,
			}
		}

		if err != nil {
			lastErr = err
		} else {
			lastErr = fmt.Errorf("unexpected status code: got %d, expected %d", res.StatusCode, expectedStatus)
			statusCode = res.StatusCode
			latency = res.Latency
		}

		// If this was our final attempt, break out
		if attempt > maxRetries {
			break
		}

		// Calculate jittered exponential backoff for this attempt
		sleepDelay := CalculateJitteredDelay(initialDelay, attempt)

		slog.Default().Warn("Endpoint probe attempt failed, scheduling backoff retry",
			"endpoint", name,
			"attempt", fmt.Sprintf("%d/%d", attempt, maxRetries),
			"next_retry_in", sleepDelay.Round(time.Second).String(),
			"error", lastErr,
		)

		// Backoff sleep before next attempt
		select {
		case <-ctx.Done():
			return CheckResult{
				EndpointName: name,
				URL:          url,
				IsHealthy:    false,
				StatusCode:   statusCode,
				Latency:      latency,
				Error:        ctx.Err(),
			}
		case <-time.After(sleepDelay):
			// Proceed to next attempt
		}
	}

	return CheckResult{
		EndpointName: name,
		URL:          url,
		IsHealthy:    false,
		StatusCode:   statusCode,
		Latency:      latency,
		Error:        lastErr,
	}
}

type rawResult struct {
	StatusCode int
	Latency    time.Duration
}

func executeCheck(ctx context.Context, targetURL string, timeout time.Duration) (rawResult, error) {
	if IsSTUNURL(targetURL) {
		host, port, transport, err := ParseSTUNTarget(targetURL)
		if err != nil {
			return rawResult{}, fmt.Errorf("parsing coturn stun target %q: %w", targetURL, err)
		}
		targetAddr := net.JoinHostPort(host, strconv.Itoa(port))
		return ProbeCoturn(ctx, targetAddr, transport, timeout)
	}

	if IsSSHURL(targetURL) {
		host, port, err := ParseSSHTarget(targetURL)
		if err != nil {
			return rawResult{}, fmt.Errorf("parsing ssh target %q: %w", targetURL, err)
		}
		targetAddr := net.JoinHostPort(host, strconv.Itoa(port))
		return ProbeSSH(ctx, targetAddr, timeout)
	}

	client := &http.Client{
		Timeout: timeout,
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, targetURL, nil)
	if err != nil {
		return rawResult{}, err
	}
	req.Header.Set("User-Agent", "Jerry-Health-Monitor/1.0")

	start := time.Now()
	resp, err := client.Do(req)
	latency := time.Since(start)

	if err != nil {
		return rawResult{Latency: latency}, err
	}
	defer resp.Body.Close()

	// Drain body up to 4KB to allow connection reuse
	_, _ = io.CopyN(io.Discard, resp.Body, 4096)

	return rawResult{
		StatusCode: resp.StatusCode,
		Latency:    latency,
	}, nil
}
