Here is the comprehensive, production-grade technical specification for your Go-based health monitoring daemon named Jerry. It covers concurrent target polling, declarative YAML configuration with multiple endpoints, exponential backoff retries, multi-channel alerting (Telegram, REST APIs, and SMTP) with per-channel delivery tracking, and SQLite-backed deduplication to prevent alert fatigue.

---

## 1. System Architecture & Component Layout

The application follows a clean layered architecture designed for concurrency and testability:

* **Config Loader (`config/`):** Parses and strictly validates the YAML configuration (unknown fields are rejected). Secrets and deployment values are configured directly in the YAML files; `.env` files are not used.
* **State Store (`storage/`):** Manages an embedded SQLite database (`modernc.org/sqlite`, WAL mode) to track endpoint health, cooldown timestamps, and a per-channel delivery journal so partial notification failures are retried independently.
* **Poller Engine (`poller/`):** A worker pool leveraging Go routines and channels to concurrently check each endpoint at its specified interval.
* **Retry & Backoff (`poller/retry.go`):** Implements jittered exponential backoff starting at the configured initial delay.
* **Notifier Router (`notifier/`):** Dispatches alerts simultaneously across Telegram (Telegram Bot API), Generic REST Webhooks, and SMTP Email, returning one result per channel.
* **Metrics (`metrics/`):** Optional dependency-free Prometheus text endpoint for check results, endpoint health, pending deliveries, and per-channel alert outcomes.

### Recommended Project Structure

```text
health-monitor/
├── cmd/
│   └── monitor/
│       └── main.go
├── internal/
│   ├── config/
│   │   └── config.go
│   ├── poller/
│   │   ├── engine.go
│   │   ├── checker.go
│   │   └── retry.go
│   ├── storage/
│   │   └── db.go
│   ├── notifier/
│   │   ├── router.go
│   │   ├── telegram.go
│   │   ├── webhook.go
│   │   └── smtp.go
│   └── metrics/
│       └── metrics.go
├── configs/
│   └── config.yaml
├── data/
│   └── monitor.db
├── Dockerfile
├── docker-compose.yml
├── go.mod
└── go.sum

```

---

## 2. Declarative Configuration Schema (`configs/config.yaml`)

This schema supports multiple endpoints, configurable alert throttles/spam control, global and per-endpoint alert channels, and SQLite storage pathing.

```yaml
server:
  db_path: "/app/data/monitor.db"
  log_level: "info"
  # Optional Prometheus text endpoint. Leave unset/empty to disable.
  metrics_addr: "127.0.0.1:9090"

alert_channels:
  - name: "Telegram"
    telegram:
      enabled: true
      bot_token: "replace-with-your-telegram-bot-token"
      chat_id: "-100123456722"

  - name: "RestAPI"
    rest_api:
      enabled: true
      endpoint: "https://ops.internal.net/webhook/alert"
      method: "POST"
      headers:
        Authorization: "Bearer replace-with-your-webhook-token"

  - name: "Email"
    email:
      enabled: true
      smtp_host: "smtp.sendgrid.net"
      smtp_port: 587
      # starttls (default for 587), implicit (usually 465), or none
      tls_mode: "starttls"
      username: "apikey"
      password: "replace-with-your-smtp-password"
      from: "alerts@example.com"
      to:
        - "oncall@example.com"
        - "founders@example.com"

# Default spam control settings (can be overridden per endpoint)
defaults:
  retry_initial_delay: "1m"
  max_retries: 3
  # Prevent repeat alerts for the same ongoing failure within this window
  alert_cooldown: "30m"

endpoints:
  - name: "Example Health API"
    url: "https://api.example.com/health"
    interval: "30s"
    timeout: "10s"
    expected_status: 200
    alert_channels:
      - name: "Email"
      - name: "Telegram"

  - name: "Internal Sync Worker"
    url: "http://sync-worker:8080/ping"
    interval: "1m"
    timeout: "5s"
    expected_status: 200
    alert_channels:
      - name: "Telegram"
      - name: "RestAPI"

```

---

## 3. Core Implementation Blueprint

### A. SQLite State Persistence (`internal/storage/db.go`)

The store keeps two related records:

- `endpoint_states` tracks the current health of each endpoint, its consecutive
  failure count, and the cooldown timestamp for delivered `DOWN` alerts.
- `channel_states` is a per-channel delivery journal. Each endpoint/channel pair
  records the last delivered status, any still-pending status, the last delivery
  time, failed attempt count, and the last error.

Splitting delivery state per channel means a successful Telegram alert is not
re-sent just because the SMTP channel failed. Only the channels that still owe a
delivery are retried on the next check.

```sql
CREATE TABLE IF NOT EXISTS endpoint_states (
    endpoint_name TEXT PRIMARY KEY,
    is_healthy BOOLEAN,
    last_checked DATETIME,
    last_alerted DATETIME,
    consecutive_failures INTEGER,
    last_notified_status TEXT
);

CREATE TABLE IF NOT EXISTS channel_states (
    endpoint_name TEXT NOT NULL,
    channel_name TEXT NOT NULL,
    last_status TEXT NOT NULL DEFAULT '',
    pending_status TEXT NOT NULL DEFAULT '',
    last_notified DATETIME,
    attempts INTEGER NOT NULL DEFAULT 0,
    last_error TEXT NOT NULL DEFAULT '',
    PRIMARY KEY (endpoint_name, channel_name)
);

CREATE INDEX IF NOT EXISTS idx_channel_states_endpoint
    ON channel_states(endpoint_name);
```

`NewDB` runs with `journal_mode=WAL`, `busy_timeout=5000`, and
`synchronous=NORMAL`. Schema creation is idempotent, and `ensureColumn` adds
`last_notified_status` to databases created by older releases.

The core state transition is `Observe`, which records one probe result and
returns the outstanding per-channel deliveries:

```go
type Delivery struct {
    Channel string
    Status  string // "DOWN" or "RESOLVED"
}

type AlertDecision struct {
    ShouldNotify        bool
    Status              string
    Deliveries          []Delivery
    PreviousHealthy     bool
    CurrentHealthy      bool
    ConsecutiveFailures int
}

func (db *DB) Observe(endpointName string, channels []string, cooldown time.Duration, isHealthy bool) (AlertDecision, error)
```

Transition rules:

- **First failure / new outage:** every configured channel is marked
  `pending_status = 'DOWN'`.
- **Ongoing outage inside the cooldown:** only channels whose previous delivery
  failed (still `pending_status = 'DOWN'`) are retried.
- **Cooldown elapsed:** a fresh `DOWN` event starts for every configured channel.
- **New channel during an outage:** a channel with no existing journal row is
  sent the current `DOWN` even if other channels are inside the cooldown.
- **Recovery:** only channels whose `last_status` is `DOWN` are owed a
  `RESOLVED`. A `DOWN` that was never delivered is canceled instead of sending a
  lone recovery, while an undelivered `RESOLVED` keeps being retried.
- **Removed channels:** journal rows for channels no longer configured are
  deleted so they cannot block status advancement forever.

Delivery results are recorded individually:

```go
func (db *DB) MarkChannelNotified(endpointName, channel, status string, at time.Time) error
func (db *DB) MarkChannelFailed(endpointName, channel, status, errorMessage string) error
```

`MarkChannelNotified` clears the matching pending status and resets the failure
counter. `MarkChannelFailed` increments `attempts` and stores `last_error` while
leaving the pending status intact, so the next scheduled check retries only that
channel. The endpoint's `last_notified_status` advances to `RESOLVED` only after
no channel still owes a delivery.

### B. Retry Logic with Exponential Backoff (`internal/poller/checker.go`)

Performs the initial check and executes up to 3 retries with a 1-minute initial backoff delay upon failure before confirming an outage.

Network availability is checked only after an endpoint probe fails. If the
network probe fails, the engine enters a global outage state: it pauses all
endpoint checks, does not change endpoint state or dispatch alerts, and probes
network availability every minute. Once the probe succeeds, endpoint scheduling
resumes normally.

```go
package poller

import (
	"context"
	"fmt"
	"net/http"
	"time"
)

type CheckResult struct {
	EndpointName string
	URL          string
	IsHealthy    bool
	StatusCode   int
	Latency      time.Duration
	Error        error
}

func CheckWithRetry(ctx context.Context, name, url string, timeout time.Duration, expectedStatus, maxRetries int, initialDelay time.Duration) CheckResult {
	var lastErr error
	var statusCode int
	var latency time.Duration

	delay := initialDelay

	for attempt := 1; attempt <= maxRetries+1; attempt++ {
		res, err := executeCheck(ctx, url, timeout)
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

		// Backoff sleep before next attempt
		select {
		case <-ctx.Done():
			return CheckResult{EndpointName: name, URL: url, IsHealthy: false, Error: ctx.Err()}
		case <-time.After(delay):
			delay *= 2 // Exponential backoff (1m -> 2m -> 4m)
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

func executeCheck(ctx context.Context, url string, timeout time.Duration) (rawResult, error) {
	client := &http.Client{Timeout: timeout}
	req, err := http.NewRequestWithContext(ctx, "GET", url, nil)
	if err != nil {
		return rawResult{}, err
	}

	start := time.Now()
	resp, err := client.Do(req)
	latency := time.Since(start)

	if err != nil {
		return rawResult{}, err
	}
	defer resp.Body.Close()

	return rawResult{StatusCode: resp.StatusCode, Latency: latency}, nil
}

```

---

## 4. Alerting, SMTP Security, and Metrics

### Per-channel dispatch

`notifier.Router.Dispatch` deduplicates channel names and sends to all targets
concurrently, returning one result per channel:

```go
type DeliveryResult struct {
    Channel string
    Err     error
}
```

The engine marks each result separately with `MarkChannelNotified` or
`MarkChannelFailed`. A missing channel is reported as a delivery failure rather
than silently succeeding, and an in-flight notification is bounded to 15 seconds.

### SMTP transport security

The SMTP notifier supports three modes:

| Mode | Behavior |
| --- | --- |
| `starttls` | Default. STARTTLS is required; a server without it is rejected rather than downgraded to plaintext. |
| `implicit` | TLS from the first byte (SMTPS, typically port 465). The default when `smtp_port` is 465. |
| `none` | Explicit plaintext, intended only for trusted local relays. |

Certificates are always verified, TLS 1.2 is the minimum, and dial/handshake/IO
inherit the calling context with a bounded deadline. Addresses are validated at
config load time, and header values are sanitized so alert text containing CR/LF
cannot inject extra SMTP headers.

### Metrics

Set `server.metrics_addr` to expose a Prometheus text endpoint:

```yaml
server:
  metrics_addr: "127.0.0.1:9090"
```

| Metric | Type | Description |
| --- | --- | --- |
| `jerry_checks_total` | counter | Checks by endpoint and `healthy`/`failed` result |
| `jerry_endpoint_healthy` | gauge | `1` if the last check succeeded, otherwise `0` |
| `jerry_endpoint_last_check_timestamp_seconds` | gauge | Unix timestamp of the last check |
| `jerry_pending_deliveries` | gauge | Channel deliveries still awaiting acknowledgement |
| `jerry_alerts_delivered_total` | counter | Accepted deliveries by channel and status |
| `jerry_alerts_failed_total` | counter | Rejected delivery attempts by channel and status |

The endpoint is disabled by default and shuts down with the rest of the daemon.

---

## 5. Deployment (`docker-compose.yml` & `Dockerfile`)

### Dockerfile

```dockerfile
# Build stage
FROM golang:1.25-alpine AS builder
WORKDIR /app
COPY go.mod go.sum* ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-w -s" -o /app/bin/monitor ./cmd/monitor

# Runtime stage
FROM alpine:3.22
WORKDIR /app
RUN apk add --no-cache ca-certificates tzdata \
    && addgroup -S -g 1000 app \
    && adduser -S -u 1000 -G app -h /app -s /sbin/nologin app \
    && mkdir -p /app/data /app/configs \
    && chown -R app:app /app

VOLUME ["/app/data", "/app/configs"]
USER app
ENTRYPOINT ["/app/monitor"]
```

The runtime image uses an unprivileged UID/GID (`1000:1000`). When the
bind-mounted host data directory is owned by a different account, set ownership
to UID/GID `1000:1000`.

### `docker-compose.yml`

```yaml
services:
  health-monitor:
    build: .
    image: health-monitor:latest
    container_name: health-monitor-daemon
    restart: unless-stopped
    user: "1000:1000"
    security_opt:
      - no-new-privileges:true
    volumes:
      - ./configs:/app/configs:ro
      - ./data:/app/data
    command: ["--config", "/app/configs/config.yaml"]
```

---
