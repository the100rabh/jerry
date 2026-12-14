package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestConfigLoadAndValidate(t *testing.T) {
	t.Setenv("TEST_TELEGRAM_TOKEN", "mock-telegram-token")
	t.Setenv("TEST_OPS_TOKEN", "mock-webhook-token")
	t.Setenv("TEST_SMTP_PASS", "mock-smtp-password")

	yamlContent := `
server:
  db_path: "/tmp/test-monitor.db"
  log_level: "debug"

alert_channels:
  - name: "Telegram"
    telegram:
      enabled: true
      bot_token: "${TEST_TELEGRAM_TOKEN}"
      chat_id: "-100123"
  - name: "RestAPI"
    rest_api:
      enabled: true
      endpoint: "https://example.com/alerts"
      method: "POST"
      headers:
        Authorization: "Bearer ${TEST_OPS_TOKEN}"
  - name: "Email"
    email:
      enabled: true
      smtp_host: "smtp.example.com"
      smtp_port: 587
      username: "user"
      password: "${TEST_SMTP_PASS}"
      from: "alerts@example.com"
      to:
        - "oncall@example.com"

defaults:
  retry_initial_delay: "30s"
  max_retries: 4
  alert_cooldown: "15m"

endpoints:
  - name: "Test API"
    url: "https://api.example.com/health"
    interval: "20s"
    timeout: "8s"
    expected_status: 200
    alert_channels:
      - name: "Telegram"
      - name: "RestAPI"
`

	tmpDir := t.TempDir()
	configPath := filepath.Join(tmpDir, "config.yaml")
	if err := os.WriteFile(configPath, []byte(yamlContent), 0644); err != nil {
		t.Fatalf("failed to write test config file: %v", err)
	}

	cfg, err := Load(configPath)
	if err != nil {
		t.Fatalf("unexpected error loading config: %v", err)
	}

	if cfg.Server.DBPath != "/tmp/test-monitor.db" {
		t.Errorf("expected db_path /tmp/test-monitor.db, got %s", cfg.Server.DBPath)
	}
	if cfg.Server.LogLevel != "debug" {
		t.Errorf("expected log_level debug, got %s", cfg.Server.LogLevel)
	}

	// Verify env var substitution
	if cfg.AlertChannels[0].Telegram.BotToken != "mock-telegram-token" {
		t.Errorf("expected expanded token 'mock-telegram-token', got %s", cfg.AlertChannels[0].Telegram.BotToken)
	}
	if cfg.AlertChannels[1].RestAPI.Headers["Authorization"] != "Bearer mock-webhook-token" {
		t.Errorf("expected expanded webhook header, got %s", cfg.AlertChannels[1].RestAPI.Headers["Authorization"])
	}

	// Verify defaults
	if cfg.Defaults.MaxRetries == nil || *cfg.Defaults.MaxRetries != 4 {
		t.Errorf("expected max_retries 4, got %v", cfg.Defaults.MaxRetries)
	}

	// Verify endpoint settings
	if len(cfg.Endpoints) != 1 {
		t.Fatalf("expected 1 endpoint, got %d", len(cfg.Endpoints))
	}
	ep := cfg.Endpoints[0]
	if ep.Name != "Test API" {
		t.Errorf("expected endpoint name 'Test API', got %s", ep.Name)
	}
	if ep.GetInterval() != 20*time.Second {
		t.Errorf("expected interval 20s, got %v", ep.GetInterval())
	}
	if ep.GetTimeout() != 8*time.Second {
		t.Errorf("expected timeout 8s, got %v", ep.GetTimeout())
	}
	if ep.GetMaxRetries(cfg.Defaults) != 4 {
		t.Errorf("expected fallback to default retries 4, got %d", ep.GetMaxRetries(cfg.Defaults))
	}
	if ep.GetAlertCooldown(cfg.Defaults) != 15*time.Minute {
		t.Errorf("expected fallback cooldown 15m, got %v", ep.GetAlertCooldown(cfg.Defaults))
	}

	channels := ep.GetChannelNames()
	if len(channels) != 2 || channels[0] != "Telegram" || channels[1] != "RestAPI" {
		t.Errorf("unexpected channels: %v", channels)
	}
}

func TestConfigValidationErrors(t *testing.T) {
	tests := []struct {
		name        string
		yaml        string
		errContains string
	}{
		{
			name: "missing db_path",
			yaml: `
server:
  db_path: ""
endpoints:
  - name: "API"
    url: "https://example.com"
    interval: "10s"
    timeout: "2s"
`,
			errContains: "server.db_path must not be empty",
		},
		{
			name: "unknown channel referenced in endpoint",
			yaml: `
server:
  db_path: "/tmp/db.sqlite"
alert_channels:
  - name: "Telegram"
    telegram:
      enabled: true
      bot_token: "tok"
      chat_id: "123"
endpoints:
  - name: "API"
    url: "https://example.com"
    interval: "10s"
    timeout: "2s"
    alert_channels:
      - name: "NonExistentChannel"
`,
			errContains: "references unknown alert channel",
		},
		{
			name: "invalid endpoint URL",
			yaml: `
server:
  db_path: "/tmp/db.sqlite"
endpoints:
  - name: "API"
    url: "ftp://invalid-scheme"
    interval: "10s"
    timeout: "2s"
`,
			errContains: "invalid http/https url",
		},
		{
			name: "coturn missing host and ip",
			yaml: `
server:
  db_path: "/tmp/db.sqlite"
endpoints:
  - name: "Coturn"
    type: "coturn"
    port: 3478
    interval: "10s"
    timeout: "2s"
`,
			errContains: "coturn host or ip cannot be empty",
		},
		{
			name: "coturn invalid transport",
			yaml: `
server:
  db_path: "/tmp/db.sqlite"
endpoints:
  - name: "Coturn"
    type: "coturn"
    host: "10.0.0.1"
    port: 3478
    transport: "sctp"
    interval: "10s"
    timeout: "2s"
`,
			errContains: "invalid coturn transport",
		},
		{
			name: "ssh invalid port",
			yaml: `
server:
  db_path: "/tmp/db.sqlite"
endpoints:
  - name: "SSH"
    type: "ssh"
    host: "10.0.0.1"
    port: 70000
    interval: "10s"
    timeout: "2s"
`,
			errContains: "invalid ssh port",
		},
		{
			name: "ssh missing host",
			yaml: `
server:
  db_path: "/tmp/db.sqlite"
endpoints:
  - name: "SSH"
    type: "ssh"
    port: 22
    interval: "10s"
    timeout: "2s"
`,
			errContains: "ssh host or ip cannot be empty",
		},
		{
			name: "ssh negative port",
			yaml: `
server:
  db_path: "/tmp/db.sqlite"
endpoints:
  - name: "SSH"
    type: "ssh"
    ip: "10.0.0.1"
    port: -22
    interval: "10s"
    timeout: "2s"
`,
			errContains: "invalid ssh port",
		},
		{
			name: "ssh invalid url port",
			yaml: `
server:
  db_path: "/tmp/db.sqlite"
endpoints:
  - name: "SSH"
    url: "ssh://10.0.0.1:0"
    interval: "10s"
    timeout: "2s"
`,
			errContains: "invalid ssh port",
		},
		{
			name: "ssh incompatible url scheme",
			yaml: `
server:
  db_path: "/tmp/db.sqlite"
endpoints:
  - name: "SSH"
    type: "ssh"
    url: "https://10.0.0.1"
    interval: "10s"
    timeout: "2s"
`,
			errContains: "incompatible url",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			tmpDir := t.TempDir()
			path := filepath.Join(tmpDir, "config.yaml")
			_ = os.WriteFile(path, []byte(tc.yaml), 0644)
			_, err := Load(path)
			if err == nil {
				t.Fatalf("expected error containing %q, got nil", tc.errContains)
			}
			if !strings.Contains(err.Error(), tc.errContains) {
				t.Errorf("expected error containing %q, got %q", tc.errContains, err.Error())
			}
		})
	}
}

func TestCoturnEndpointConfig(t *testing.T) {
	yamlContent := `
server:
  db_path: "/tmp/test-coturn.db"

endpoints:
  - name: "Coturn IP UDP"
    type: "coturn"
    ip: "192.168.1.50"
    port: 3478
    transport: "udp"
    interval: "15s"
    timeout: "3s"

  - name: "Coturn Host TCP"
    type: "coturn"
    host: "turn.example.com"
    port: 5349
    transport: "tcp"
    interval: "30s"
    timeout: "5s"

  - name: "Coturn URL shorthand"
    url: "stun://10.0.0.1:3478?transport=udp"
    interval: "20s"
    timeout: "4s"
`
	tmpDir := t.TempDir()
	configPath := filepath.Join(tmpDir, "config.yaml")
	if err := os.WriteFile(configPath, []byte(yamlContent), 0644); err != nil {
		t.Fatalf("failed to write config: %v", err)
	}

	cfg, err := Load(configPath)
	if err != nil {
		t.Fatalf("unexpected error loading coturn config: %v", err)
	}

	if len(cfg.Endpoints) != 3 {
		t.Fatalf("expected 3 endpoints, got %d", len(cfg.Endpoints))
	}

	ep1 := cfg.Endpoints[0]
	if !ep1.IsCoturn() {
		t.Errorf("ep1: expected IsCoturn to be true")
	}
	if ep1.GetHost() != "192.168.1.50" || ep1.GetPort() != 3478 || ep1.GetTransport() != "udp" {
		t.Errorf("ep1: unexpected settings: host=%s port=%d transport=%s", ep1.GetHost(), ep1.GetPort(), ep1.GetTransport())
	}
	if ep1.URL != "stun://192.168.1.50:3478?transport=udp" {
		t.Errorf("ep1: unexpected generated URL %s", ep1.URL)
	}

	ep2 := cfg.Endpoints[1]
	if !ep2.IsCoturn() {
		t.Errorf("ep2: expected IsCoturn to be true")
	}
	if ep2.GetHost() != "turn.example.com" || ep2.GetPort() != 5349 || ep2.GetTransport() != "tcp" {
		t.Errorf("ep2: unexpected settings: host=%s port=%d transport=%s", ep2.GetHost(), ep2.GetPort(), ep2.GetTransport())
	}

	ep3 := cfg.Endpoints[2]
	if !ep3.IsCoturn() {
		t.Errorf("ep3: expected IsCoturn to be true")
	}
	if ep3.GetHost() != "10.0.0.1" || ep3.GetPort() != 3478 || ep3.GetTransport() != "udp" {
		t.Errorf("ep3: unexpected settings: host=%s port=%d transport=%s", ep3.GetHost(), ep3.GetPort(), ep3.GetTransport())
	}
}

func TestSSHEndpointConfig(t *testing.T) {
	yamlContent := `
server:
  db_path: "/tmp/test-ssh.db"

endpoints:
  - name: "SSH by host and port"
    type: "ssh"
    host: "203.0.113.10"
    port: 2222
    interval: "30s"
    timeout: "5s"

  - name: "SSH by IP with default port"
    type: "ssh"
    ip: "203.0.113.11"
    interval: "30s"
    timeout: "5s"

  - name: "SSH URL with userinfo"
    url: "ssh://deploy@203.0.113.12:2200"
    interval: "30s"
    timeout: "5s"

  - name: "SSH with custom expected status"
    type: "ssh"
    host: "203.0.113.13"
    port: 22
    expected_status: 22
    interval: "30s"
    timeout: "5s"
`
	tmpDir := t.TempDir()
	configPath := filepath.Join(tmpDir, "config.yaml")
	if err := os.WriteFile(configPath, []byte(yamlContent), 0644); err != nil {
		t.Fatalf("failed to write config: %v", err)
	}

	cfg, err := Load(configPath)
	if err != nil {
		t.Fatalf("unexpected error loading ssh config: %v", err)
	}

	if len(cfg.Endpoints) != 4 {
		t.Fatalf("expected 4 endpoints, got %d", len(cfg.Endpoints))
	}

	ep1 := cfg.Endpoints[0]
	if !ep1.IsSSH() || ep1.IsCoturn() {
		t.Errorf("ep1: expected SSH endpoint not to be classified as coturn (ssh=%v coturn=%v)", ep1.IsSSH(), ep1.IsCoturn())
	}
	if ep1.Type != "ssh" {
		t.Errorf("ep1: expected type ssh, got %q", ep1.Type)
	}
	if ep1.URL != "ssh://203.0.113.10:2222" {
		t.Errorf("ep1: unexpected generated URL %q", ep1.URL)
	}
	if ep1.GetPort() != 2222 {
		t.Errorf("ep1: expected port 2222, got %d", ep1.GetPort())
	}
	if ep1.ExpectedStatus != 200 {
		t.Errorf("ep1: expected synthetic status 200, got %d", ep1.ExpectedStatus)
	}

	ep2 := cfg.Endpoints[1]
	if !ep2.IsSSH() || ep2.IsCoturn() {
		t.Errorf("ep2: expected SSH endpoint not to be classified as coturn (ssh=%v coturn=%v)", ep2.IsSSH(), ep2.IsCoturn())
	}
	if ep2.URL != "ssh://203.0.113.11:22" {
		t.Errorf("ep2: unexpected generated URL %q", ep2.URL)
	}
	if ep2.GetPort() != 22 {
		t.Errorf("ep2: expected default port 22, got %d", ep2.GetPort())
	}

	ep3 := cfg.Endpoints[2]
	if !ep3.IsSSH() || ep3.IsCoturn() {
		t.Errorf("ep3: expected SSH endpoint not to be classified as coturn (ssh=%v coturn=%v)", ep3.IsSSH(), ep3.IsCoturn())
	}
	if ep3.GetHost() != "203.0.113.12" {
		t.Errorf("ep3: expected userinfo to be stripped from host, got %q", ep3.GetHost())
	}
	if ep3.GetPort() != 2200 {
		t.Errorf("ep3: expected port 2200, got %d", ep3.GetPort())
	}
	if ep3.URL != "ssh://203.0.113.12:2200" {
		t.Errorf("ep3: unexpected generated URL %q", ep3.URL)
	}

	ep4 := cfg.Endpoints[3]
	if ep4.ExpectedStatus != 200 {
		t.Errorf("ep4: expected SSH expected_status to be normalized to 200, got %d", ep4.ExpectedStatus)
	}
}

func TestEnvExpansionWithDefaults(t *testing.T) {
	t.Setenv("TEST_EXISTING_VAR", "active-value")

	res1 := expandEnvWithDefaults("Value: ${TEST_EXISTING_VAR:-default-val}")
	if res1 != "Value: active-value" {
		t.Errorf("expected 'Value: active-value', got %q", res1)
	}

	res2 := expandEnvWithDefaults("Value: ${TEST_NON_EXISTENT_VAR:-default-val}")
	if res2 != "Value: default-val" {
		t.Errorf("expected 'Value: default-val', got %q", res2)
	}

	res3 := expandEnvWithDefaults("Value: ${TEST_EXISTING_VAR}")
	if res3 != "Value: active-value" {
		t.Errorf("expected 'Value: active-value', got %q", res3)
	}
}

func loadConfigString(t *testing.T, yamlContent string) (*Config, error) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte(yamlContent), 0644); err != nil {
		t.Fatalf("failed to write config: %v", err)
	}
	return Load(path)
}

func TestConfigMaxRetriesZeroIsPreserved(t *testing.T) {
	cfg, err := loadConfigString(t, `
server:
  db_path: "/tmp/test.db"
defaults:
  retry_initial_delay: "1s"
  max_retries: 0
  alert_cooldown: "1m"
endpoints:
  - name: "API"
    url: "https://example.com"
    interval: "10s"
    timeout: "2s"
`)
	if err != nil {
		t.Fatalf("unexpected config error: %v", err)
	}
	if cfg.Defaults.MaxRetries == nil || *cfg.Defaults.MaxRetries != 0 {
		t.Fatalf("expected max_retries to remain 0, got %v", cfg.Defaults.MaxRetries)
	}
	if got := cfg.Endpoints[0].GetMaxRetries(cfg.Defaults); got != 0 {
		t.Errorf("expected endpoint max retries 0, got %d", got)
	}
}

func TestConfigEmailTLSModeDefaults(t *testing.T) {
	cfg, err := loadConfigString(t, `
server:
  db_path: "/tmp/test.db"
alert_channels:
  - name: "SMTP587"
    email:
      enabled: true
      smtp_host: "smtp.example.com"
      smtp_port: 587
      from: "alerts@example.com"
      to: ["oncall@example.com"]
  - name: "SMTP465"
    email:
      enabled: true
      smtp_host: "smtp.example.com"
      smtp_port: 465
      from: "alerts@example.com"
      to: ["oncall@example.com"]
endpoints:
  - name: "API"
    url: "https://example.com"
    interval: "10s"
    timeout: "2s"
`)
	if err != nil {
		t.Fatalf("unexpected config error: %v", err)
	}
	if got := cfg.AlertChannels[0].Email.TLSMode; got != "starttls" {
		t.Errorf("expected port 587 to default to starttls, got %q", got)
	}
	if got := cfg.AlertChannels[1].Email.TLSMode; got != "implicit" {
		t.Errorf("expected port 465 to default to implicit TLS, got %q", got)
	}
}

func TestConfigStrictValidation(t *testing.T) {
	tests := []struct {
		name        string
		yaml        string
		errContains string
	}{
		{
			name: "unknown yaml field",
			yaml: `
server:
  db_path: "/tmp/test.db"
  unexpected_setting: true
endpoints:
  - name: "API"
    url: "https://example.com"
    interval: "10s"
    timeout: "2s"
`,
			errContains: "unexpected_setting",
		},
		{
			name: "invalid log level",
			yaml: `
server:
  db_path: "/tmp/test.db"
  log_level: "verbose"
endpoints:
  - name: "API"
    url: "https://example.com"
    interval: "10s"
    timeout: "2s"
`,
			errContains: "server.log_level",
		},
		{
			name: "invalid metrics address",
			yaml: `
server:
  db_path: "/tmp/test.db"
  metrics_addr: "127.0.0.1:notaport"
endpoints:
  - name: "API"
    url: "https://example.com"
    interval: "10s"
    timeout: "2s"
`,
			errContains: "metrics_addr",
		},
		{
			name: "zero interval",
			yaml: `
server:
  db_path: "/tmp/test.db"
endpoints:
  - name: "API"
    url: "https://example.com"
    interval: "0s"
    timeout: "2s"
`,
			errContains: "interval must be greater than zero",
		},
		{
			name: "negative timeout",
			yaml: `
server:
  db_path: "/tmp/test.db"
endpoints:
  - name: "API"
    url: "https://example.com"
    interval: "10s"
    timeout: "-1s"
`,
			errContains: "timeout must be greater than zero",
		},
		{
			name: "unsupported endpoint type",
			yaml: `
server:
  db_path: "/tmp/test.db"
endpoints:
  - name: "API"
    type: "gopher"
    url: "https://example.com"
    interval: "10s"
    timeout: "2s"
`,
			errContains: "unsupported type",
		},
		{
			name: "duplicate endpoint channel",
			yaml: `
server:
  db_path: "/tmp/test.db"
alert_channels:
  - name: "Telegram"
    telegram:
      enabled: true
      bot_token: "tok"
      chat_id: "123"
endpoints:
  - name: "API"
    url: "https://example.com"
    interval: "10s"
    timeout: "2s"
    alert_channels:
      - name: "Telegram"
      - name: "Telegram"
`,
			errContains: "more than once",
		},
		{
			name: "multiple notifier types on one channel",
			yaml: `
server:
  db_path: "/tmp/test.db"
alert_channels:
  - name: "Mixed"
    telegram:
      enabled: true
      bot_token: "tok"
      chat_id: "123"
    rest_api:
      enabled: true
      endpoint: "https://example.com/hook"
endpoints:
  - name: "API"
    url: "https://example.com"
    interval: "10s"
    timeout: "2s"
`,
			errContains: "exactly one notifier type",
		},
		{
			name: "invalid email address",
			yaml: `
server:
  db_path: "/tmp/test.db"
alert_channels:
  - name: "Email"
    email:
      enabled: true
      smtp_host: "smtp.example.com"
      from: "not-an-address"
      to: ["oncall@example.com"]
endpoints:
  - name: "API"
    url: "https://example.com"
    interval: "10s"
    timeout: "2s"
`,
			errContains: "invalid email from address",
		},
		{
			name: "invalid email tls mode",
			yaml: `
server:
  db_path: "/tmp/test.db"
alert_channels:
  - name: "Email"
    email:
      enabled: true
      smtp_host: "smtp.example.com"
      tls_mode: "ssl3"
      from: "alerts@example.com"
      to: ["oncall@example.com"]
endpoints:
  - name: "API"
    url: "https://example.com"
    interval: "10s"
    timeout: "2s"
`,
			errContains: "invalid email tls_mode",
		},
		{
			name: "invalid rest method",
			yaml: `
server:
  db_path: "/tmp/test.db"
alert_channels:
  - name: "Hook"
    rest_api:
      enabled: true
      endpoint: "https://example.com/hook"
      method: "BAD METHOD"
endpoints:
  - name: "API"
    url: "https://example.com"
    interval: "10s"
    timeout: "2s"
`,
			errContains: "invalid rest_api method",
		},
		{
			name: "negative endpoint max retries",
			yaml: `
server:
  db_path: "/tmp/test.db"
endpoints:
  - name: "API"
    url: "https://example.com"
    interval: "10s"
    timeout: "2s"
    max_retries: -1
`,
			errContains: "max_retries cannot be negative",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := loadConfigString(t, tc.yaml)
			if err == nil {
				t.Fatalf("expected error containing %q, got nil", tc.errContains)
			}
			if !strings.Contains(err.Error(), tc.errContains) {
				t.Errorf("expected error containing %q, got %q", tc.errContains, err.Error())
			}
		})
	}
}
