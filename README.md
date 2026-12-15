# Jerry Health Monitor

A production-grade, concurrent Go-based health monitoring daemon with declarative YAML configuration, exponential backoff retries with jitter, multi-channel alerting (Telegram, REST APIs, and SMTP), and SQLite-backed state tracking that emits `DOWN`/`RESOLVED` transitions without duplicate alerts.

---

## Architecture Overview

```
                      ┌────────────────────────────────────────┐
                      │          configs/config.yaml           │
                      └───────────────────┬────────────────────┘
                                          │
                                          ▼
                      ┌────────────────────────────────────────┐
                      │             cmd/monitor/               │
                      │               main.go                  │
                      └───────┬───────────────────────┬────────┘
                              │                       │
                              ▼                       ▼
                  ┌──────────────────────┐ ┌──────────────────────┐
                  │   internal/storage   │ │   internal/notifier  │
                  │   (SQLite Store)     │ │   - Telegram Bot API │
                  │                      │ │   - REST Webhook     │
                  │ - Incident tracking  │ │   - SMTP Email       │
                  │ - Cooldown/Dedupe    │ └──────────▲───────────┘
                  └──────────▲───────────┘            │
                             │                        │
                             │      ┌─────────────────┴────────┐
                             └──────┤     internal/poller      │
                                    │ - Concurrent Worker Pool │
                                    │ - Jittered Backoff Retry │
                                    └──────────────────────────┘
```

- **Config Loader (`internal/config`)**: Parses YAML configuration and performs strict semantic validation.
- **State Store (`internal/storage`)**: Uses pure-Go SQLite (`modernc.org/sqlite`) for persistent incident tracking, `DOWN`/`RESOLVED` transitions, and cooldown windows that prevent duplicate alerts.
- **Poller Engine (`internal/poller`)**: Concurrently polls HTTP/HTTPS, Coturn STUN/TURN, and SSH endpoints via an asynchronous worker pool and ticker-based scheduling.
- **Network Availability Gate**: Jerry probes `https://google.com` only after an endpoint check fails. If that probe fails, all endpoint checks pause and connectivity is retried every minute until it recovers; no `DOWN`/`RESOLVED` state or alert is generated during the outage.
- **Retry & Backoff (`internal/poller/retry.go`, `checker.go`)**: Retries failed health checks using jittered exponential backoff before confirming an outage.
- **Notifier Router (`internal/notifier`)**: Concurrently dispatches alerts to Telegram, REST Webhooks, and SMTP Email.
- **Metrics (`internal/metrics`)**: Optional dependency-free Prometheus text endpoint for check results, endpoint health, pending deliveries, and per-channel alert outcomes.

---

## Directory Layout

```text
/jerry/
├── cmd/
│   └── monitor/
│       └── main.go                 # Application entry point & signal handling
├── internal/
│   ├── config/
│   │   ├── config.go               # YAML configuration loader & validator
│   │   └── config_test.go          # Config unit tests
│   ├── poller/
│   │   ├── checker.go              # Internet gate and HTTP probing with retry logic
│   │   ├── checker_test.go         # Prober & retry tests
│   │   ├── engine.go               # Concurrent worker pool & scheduler
│   │   ├── engine_test.go          # Poller integration tests
│   │   ├── retry.go                # Jittered exponential backoff calculator
│   │   ├── retry_test.go           # Backoff unit tests
│   │   ├── ssh.go                  # SSH liveness probe (TCP connect + banner)
│   │   ├── ssh_test.go             # SSH probe & target parsing tests
│   │   ├── stun.go                 # Coturn STUN/TURN probe
│   │   └── stun_test.go            # STUN probe tests
│   ├── storage/
│   │   ├── db.go                   # SQLite state persistence & alert state machine
│   │   └── db_test.go              # State transitions, retries & migration tests
│   ├── notifier/
│   │   ├── router.go               # Concurrent alert router & dispatcher
│   │   ├── telegram.go             # Telegram Bot API notifier
│   │   ├── webhook.go              # Generic REST webhook notifier
│   │   ├── smtp.go                 # SMTP email notifier (STARTTLS/implicit TLS)
│   │   └── notifier_test.go        # Multi-channel notification tests
│   └── metrics/
│       ├── metrics.go              # Prometheus-compatible metrics registry
│       └── metrics_test.go         # Metric rendering tests
├── configs/
│   ├── config.yaml                 # Local deployment config (git-ignored)
│   ├── config.example.yaml         # Sanitized configuration template
│   └── config.dev.yaml             # Local development configuration
├── data/
│   └── .gitkeep                    # Directory for SQLite database (monitor.db)
├── .dockerignore                   # Files excluded from the Docker build context
├── Dockerfile                      # Multi-stage lightweight Alpine build
├── docker-compose.yml              # Containerized daemon orchestrator
├── go.mod                          # Go module dependencies
└── spec.md                         # Technical specification
```

---

## Prerequisites & Installation

To compile and run this project, you will need either **Go 1.22+** or **Docker**.

### Option A: Install Go (on Ubuntu / Debian / Raspberry Pi OS)

If Go is not yet installed on your host machine, you can install it using `apt` or by downloading the official binary archive:

> **Note:** Distro packages are often too old to build this project (Debian
> Bookworm and Raspberry Pi OS Bookworm ship Go 1.19; Ubuntu 22.04 ships
> 1.18). The module requires **Go 1.22+**, so prefer the manual install below.

```bash
# Update package list and install Go
sudo apt-get update
sudo apt-get install -y golang-go

# Verify installation
go version
```

Or install the latest Go 1.22+ manually. Pick the archive that matches your
CPU architecture (`uname -m`): `amd64` for typical x86-64 servers, `arm64`
for Raspberry Pi 3/4/5 or Pi Zero 2 W running 64-bit Raspberry Pi OS:

```bash
# x86-64 (most PCs and servers)
wget https://go.dev/dl/go1.22.8.linux-amd64.tar.gz

# 64-bit Raspberry Pi OS (aarch64)
wget https://go.dev/dl/go1.22.8.linux-arm64.tar.gz

sudo rm -rf /usr/local/go && sudo tar -C /usr/local -xzf go1.22.8.linux-*.tar.gz
export PATH=$PATH:/usr/local/go/bin
```

### Option B: Install Docker & Docker Compose

```bash
sudo apt-get update
sudo apt-get install -y docker.io docker-compose-v2
sudo systemctl enable --now docker
```

---

## Quickstart & Running Instructions

### 1. Download Dependencies

Run inside `/jerry`:
```bash
go mod tidy
```

### 2. Run All Unit Tests

Run the comprehensive test suite across all packages:
```bash
go test -v ./...
```

To run with coverage:
```bash
go test -cover ./...
```

### 3. Run Locally

Copy the example configuration and edit secrets and deployment values directly:
```bash
cp configs/config.example.yaml configs/config.yaml
```

`configs/config.yaml` is git-ignored and may contain local secrets. The
committed `configs/config.example.yaml` is a sanitized starting point.
Configure bot tokens, webhook tokens, SMTP passwords, hostnames, IP addresses,
and other deployment values directly in the YAML file. Jerry and Docker Compose
do not read a `.env` file.

Start the daemon using the development configuration:
```bash
go run ./cmd/monitor/main.go --config configs/config.dev.yaml
```

Or run with the production config:
```bash
go run ./cmd/monitor/main.go --config configs/config.yaml
```

### 4. Run with Docker & Docker Compose

Build and launch the daemon in a detached container:
```bash
# Build the image and start the container
docker compose up --build -d

# View live container logs
docker compose logs -f

# Stop the container
docker compose down
```

The Compose service runs as the unprivileged UID/GID `1000:1000`. If the host
`./data` directory is owned by a different user, run
`sudo chown -R 1000:1000 data`.

---

## Raspberry Pi Deployment

Jerry runs on Raspberry Pi. The binary is fully static
(`CGO_ENABLED=0`) and the SQLite driver is pure Go (`modernc.org/sqlite`),
so no C toolchain or cross-compilation libraries are needed.

### Supported hardware / OS

| Hardware | Architecture | Support |
| --- | --- | --- |
| Pi 3 / 4 / 5, Pi Zero 2 W (64-bit Raspberry Pi OS) | `linux/arm64` | ✅ Recommended |
| Pi 2 / 3 / 4 (32-bit Raspberry Pi OS) | `linux/armv7` | ✅ Supported |
| Pi 1 / Zero (original, 32-bit) | `linux/armv6` | ❌ Not supported |

Use **64-bit Raspberry Pi OS** where possible: the Alpine base images used by
the Docker build are published for `arm64`/`armv7` only, and the pure-Go
SQLite driver targets `GOARM=7` and above. Pi 1 and the original Zero are
older than `armv6`/`armv7` support in the dependency stack.

### Option 1: Build directly on the Pi

The `Dockerfile` does not hard-code `GOARCH`, so building on the Pi produces
a native ARM image automatically:

```bash
cd /jerry
docker compose up --build -d
```

### Option 2: Cross-build on an x86 machine, deploy to the Pi

The Dockerfile pins the compiler to `$BUILDPLATFORM` and cross-targets
`TARGETARCH`, so cross-builds run at native speed — no QEMU emulation needed.
Always pass `--platform`, otherwise the image is built for the build
machine's architecture and the container fails with `exec format error`:

```bash
# arm64 (Pi 3/4/5, 64-bit OS)
docker buildx build --platform linux/arm64 -t health-monitor:latest --load .

# armv7 (Pi 2/3/4, 32-bit OS)
docker buildx build --platform linux/arm/v7 -t health-monitor:latest --load .
```

Then copy the project (including `docker-compose.yml`, `configs/`, and
`data/`) to the Pi and run `docker compose up -d` there, or push the image
to a registry the Pi can pull from.

### Native (non-Docker) binary

```bash
# On the Pi, with Go 1.22+ installed (see prerequisites above)
cd /jerry
go build -trimpath -ldflags="-w -s" -o monitor ./cmd/monitor
./monitor --config configs/config.yaml
```

Cross-compiling from another machine works too:

```bash
CGO_ENABLED=0 GOOS=linux GOARCH=arm64 go build -o monitor-arm64 ./cmd/monitor
```

### Pi-specific tips

- **SD card wear**: every check writes a SQLite transaction. WAL journaling
  and `synchronous=NORMAL` are already enabled, which keeps flash wear low.
  For long-lived deployments, consider storing `data/` on a USB SSD.
  Do not place `data/` on an NFS/network mount — WAL mode requires a local
  filesystem.
- **Correct clock**: TLS certificate validation and retry timing assume the
  Pi's clock is correct. Pis without an RTC should have NTP enabled
  (`timedatectl status`), which is the default on Raspberry Pi OS.
- **Low-memory models**: the worker pool is capped at 32 goroutine workers
  and the daemon's footprint is a few tens of MB, which is fine even on a
  512 MB Pi Zero 2 W.

---

## Configuration Reference (`configs/config.example.yaml`)

Start from the sanitized template and keep the real `configs/config.yaml` in
your deployment environment (it is git-ignored):

```bash
cp configs/config.example.yaml configs/config.yaml
```

```yaml
server:
  db_path: "/app/data/monitor.db" # Path to SQLite database
  log_level: "info"               # Options: debug, info, warn, error
  # Optional Prometheus text endpoint; disabled when empty.
  # metrics_addr: "127.0.0.1:9090"

alert_channels:
  - name: "Telegram"
    telegram:
      enabled: true
      bot_token: "replace-with-your-telegram-bot-token"
      chat_id: "123456"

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
      from: "alerts@gmail.com"
      to:
        - "oncall@gmail.com"

defaults:
  retry_initial_delay: "1m"       # Starting backoff delay on failure
  max_retries: 3                  # Max probe retries before alerting
  alert_cooldown: "30m"           # Cooldown window to prevent duplicate alerts

endpoints:
  # Standard HTTP/HTTPS Endpoint
  - name: "Example API"
    url: "https://api.example.com/health"
    interval: "30s"               # Check interval
    timeout: "10s"                # Request timeout
    expected_status: 200          # Expected HTTP status code
    alert_channels:
      - name: "Email"
      - name: "Telegram"

  # Remote Coturn STUN/TURN Server check by IP and Port (UDP probe)
  - name: "Primary Coturn STUN Server (UDP)"
    type: "coturn"                # Or "stun" / "turn"
    ip: "192.168.1.100"           # Server IP address
    port: 3478                    # STUN/TURN port (default: 3478)
    transport: "udp"              # "udp" (default) or "tcp"
    interval: "30s"
    timeout: "5s"
    alert_channels:
      - name: "Telegram"
      - name: "Email"

  # Remote Coturn STUN/TURN Server check by Hostname and Port (TCP probe)
  - name: "Primary Coturn STUN Server (TCP)"
    type: "coturn"
    host: "turn.example.com" # Target hostname or domain
    port: 3478
    transport: "tcp"
    interval: "1m"
    timeout: "5s"
    alert_channels:
      - name: "Telegram"
      - name: "RestAPI"

  # SSH server liveness check (TCP connect + SSH banner verification)
  - name: "Primary SSH Server"
    type: "ssh"
    host: "ssh.example.com"  # Or use "ip: 203.0.113.10"
    port: 22                      # Defaults to 22 when omitted
    interval: "30s"
    timeout: "5s"
    alert_channels:
      - name: "Telegram"
      - name: "RestAPI"

  # SSH URL shorthand is also supported
  - name: "Bastion SSH"
    url: "ssh://deploy@bastion.example.com:2222"
    interval: "1m"
    timeout: "5s"
    alert_channels:
      - name: "Telegram"
```

---

## Coturn Remote Monitoring Details

Jerry includes native, RFC 5389-compliant STUN probing to check whether a Coturn server is actually running and responding on a given IP/host and port:
- **Binding Request Probing**: Sends a 20-byte STUN Binding Request packet with magic cookie (`0x2112A442`) and random 96-bit transaction ID.
- **Protocol Verification**: Validates that the remote response is a valid STUN Binding Response (`0x0101` success or `0x0111` error) matching the transaction ID, confirming Coturn is active and answering.
- **UDP & TCP Transports**: Supports both standard STUN over UDP (WebRTC default) and STUN over TCP.
- **Address Reflection**: Decodes `XOR-MAPPED-ADDRESS` attributes returned by Coturn.

---

## SSH Monitoring Details

Jerry verifies SSH servers without authenticating or running remote commands:

- **Port liveness**: opens a TCP connection to the configured `host`/`ip` and `port`. A refused or unreachable port is reported as DOWN.
- **Service verification**: completes the SSH identification exchange (RFC 4253 §4.2), sending a client banner and requiring the server to return a valid `SSH-...` banner. An open port that does not speak SSH is reported as DOWN.
- **No credentials required**: only the pre-authentication banner exchange is performed.
- **Bounded reads**: each banner line is capped at 4 KiB to protect the monitor from misbehaving peers.
- **Synthetic status**: a successful SSH probe is recorded as status `200`. `expected_status` is normalized to `200` for SSH endpoints.

Supported endpoint fields:

| Field | Required | Description |
| --- | --- | --- |
| `type` | No | `ssh` (also inferred from an `ssh://` URL) |
| `host` / `ip` | Yes* | Target hostname or IP address |
| `port` | No | SSH port, defaults to `22` |
| `url` | Yes* | Shorthand: `ssh://[user@]host[:port]` (userinfo is ignored) |
| `interval` | Yes | Polling frequency, e.g. `30s` |
| `timeout` | Yes | Connect + banner exchange timeout, e.g. `5s` |
| `alert_channels` | No | Channels to notify when the endpoint is DOWN |

\* Provide either `host`/`ip` or a `url`, not both.

---

## Network Availability

Jerry checks `https://google.com` only when a configured endpoint check fails.
This probe uses the same endpoint timeout as the scheduled check. If Google
cannot be reached successfully, Jerry treats Internet connectivity as down:

- all configured endpoint checks are paused;
- no endpoint state is changed;
- no `DOWN` or `RESOLVED` alert is dispatched;
- the Google availability probe is retried every minute until it succeeds;
- endpoint checks resume after connectivity recovers.

This prevents a machine-wide network outage from being reported as an outage
of every individual endpoint.

---

## Alerting Behavior

- A `DOWN` notification is sent when an endpoint first fails. Repeat failures
  within `alert_cooldown` are suppressed.
- Delivery is tracked per channel. If one channel fails while another succeeds,
  only the failed channel is retried on the next check.
- A `RESOLVED` notification is sent to every channel that previously accepted
  the `DOWN` alert. Channels that never received `DOWN` do not receive a lone
  `RESOLVED`.
- If every channel fails, all deliveries are retried on the next scheduled
  check instead of waiting for the cooldown.

---

## Metrics

Set `server.metrics_addr` to expose a Prometheus-compatible endpoint:

```yaml
server:
  metrics_addr: "127.0.0.1:9090"
```

```bash
curl -s http://127.0.0.1:9090/metrics
```

Exported metrics include:

| Metric | Type | Description |
| --- | --- | --- |
| `jerry_checks_total` | counter | Checks by endpoint and `healthy`/`failed` result |
| `jerry_endpoint_healthy` | gauge | `1` if the last check succeeded, otherwise `0` |
| `jerry_endpoint_last_check_timestamp_seconds` | gauge | Unix timestamp of the last check |
| `jerry_pending_deliveries` | gauge | Channel deliveries still awaiting acknowledgement |
| `jerry_alerts_delivered_total` | counter | Accepted deliveries by channel and status |
| `jerry_alerts_failed_total` | counter | Rejected delivery attempts by channel and status |

The endpoint is disabled by default. Bind it to a private interface or protect
it with your reverse proxy/firewall when exposing it beyond localhost.

---

## Graceful Shutdown

The daemon catches `SIGINT` (Ctrl+C) and `SIGTERM` signals. Upon receiving a signal, the daemon:
1. Stops accepting new ticks and completes in-flight probes.
2. Drains the worker pool.
3. Shuts down the optional metrics HTTP server.
4. Closes the SQLite database safely.
5. Exits cleanly without corrupting state.
