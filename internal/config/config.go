package config

import (
	"bytes"
	"fmt"
	"net"
	"net/http"
	"net/mail"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// Config represents the top-level declarative configuration.
type Config struct {
	Server        ServerConfig         `yaml:"server"`
	AlertChannels []AlertChannelConfig `yaml:"alert_channels"`
	Defaults      DefaultsConfig       `yaml:"defaults"`
	Endpoints     []EndpointConfig     `yaml:"endpoints"`
}

// ServerConfig contains runtime server settings.
type ServerConfig struct {
	DBPath      string `yaml:"db_path"`
	LogLevel    string `yaml:"log_level"`
	MetricsAddr string `yaml:"metrics_addr,omitempty"`
}

// AlertChannelConfig configures a specific notification channel.
type AlertChannelConfig struct {
	Name     string          `yaml:"name"`
	Telegram *TelegramConfig `yaml:"telegram,omitempty"`
	RestAPI  *RestAPIConfig  `yaml:"rest_api,omitempty"`
	Email    *EmailConfig    `yaml:"email,omitempty"`
}

// TelegramConfig contains parameters for Telegram Bot notifications.
type TelegramConfig struct {
	Enabled  bool   `yaml:"enabled"`
	BotToken string `yaml:"bot_token"`
	ChatID   string `yaml:"chat_id"`
}

// RestAPIConfig contains parameters for generic REST Webhook notifications.
type RestAPIConfig struct {
	Enabled  bool              `yaml:"enabled"`
	Endpoint string            `yaml:"endpoint"`
	Method   string            `yaml:"method"`
	Headers  map[string]string `yaml:"headers"`
}

// EmailConfig contains parameters for SMTP Email notifications.
type EmailConfig struct {
	Enabled  bool     `yaml:"enabled"`
	SMTPHost string   `yaml:"smtp_host"`
	SMTPPort int      `yaml:"smtp_port"`
	Username string   `yaml:"username"`
	Password string   `yaml:"password"`
	From     string   `yaml:"from"`
	To       []string `yaml:"to"`
	TLSMode  string   `yaml:"tls_mode,omitempty"` // starttls (default), implicit, none
}

// DefaultsConfig contains global fallback settings for spam and retry controls.
type DefaultsConfig struct {
	RetryInitialDelay string `yaml:"retry_initial_delay"`
	MaxRetries        *int   `yaml:"max_retries,omitempty"`
	AlertCooldown     string `yaml:"alert_cooldown"`
}

// EndpointAlertChannel references an alert channel by name.
type EndpointAlertChannel struct {
	Name string `yaml:"name"`
}

// EndpointConfig defines an individual monitored target (HTTP/HTTPS, Coturn STUN/TURN, or SSH).
type EndpointConfig struct {
	Name              string                 `yaml:"name"`
	Type              string                 `yaml:"type,omitempty"` // "http" (default), "coturn", "stun", "turn", "ssh"
	URL               string                 `yaml:"url,omitempty"`
	Host              string                 `yaml:"host,omitempty"`
	IP                string                 `yaml:"ip,omitempty"`
	Port              int                    `yaml:"port,omitempty"`
	Transport         string                 `yaml:"transport,omitempty"` // "udp" (default for coturn) or "tcp"
	Interval          string                 `yaml:"interval"`
	Timeout           string                 `yaml:"timeout"`
	ExpectedStatus    int                    `yaml:"expected_status"`
	RetryInitialDelay *string                `yaml:"retry_initial_delay,omitempty"`
	MaxRetries        *int                   `yaml:"max_retries,omitempty"`
	AlertCooldown     *string                `yaml:"alert_cooldown,omitempty"`
	AlertChannels     []EndpointAlertChannel `yaml:"alert_channels"`
}

// Load reads and parses the YAML configuration file, expanding environment variables.
func Load(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("reading config file: %w", err)
	}

	// Expand environment variables with optional defaults e.g. ${COTURN_IP:-127.0.0.1}
	expanded := expandEnvWithDefaults(string(data))

	var cfg Config
	decoder := yaml.NewDecoder(bytes.NewReader([]byte(expanded)))
	decoder.KnownFields(true)
	if err := decoder.Decode(&cfg); err != nil {
		return nil, fmt.Errorf("unmarshaling config yaml: %w", err)
	}

	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("validating config: %w", err)
	}

	return &cfg, nil
}

// expandEnvWithDefaults replaces ${var} or ${var:-default} based on current environment variables.
func expandEnvWithDefaults(s string) string {
	return os.Expand(s, func(key string) string {
		if idx := strings.Index(key, ":-"); idx != -1 {
			varName := key[:idx]
			defaultVal := key[idx+2:]
			if val, ok := os.LookupEnv(varName); ok && val != "" {
				return val
			}
			return defaultVal
		}
		return os.Getenv(key)
	})
}

// Validate verifies the configuration semantics.
func (c *Config) Validate() error {
	if strings.TrimSpace(c.Server.DBPath) == "" {
		return fmt.Errorf("server.db_path must not be empty")
	}

	c.Server.LogLevel = strings.ToLower(strings.TrimSpace(c.Server.LogLevel))
	if c.Server.LogLevel == "" {
		c.Server.LogLevel = "info"
	}
	switch c.Server.LogLevel {
	case "debug", "info", "warn", "warning", "error":
	default:
		return fmt.Errorf("server.log_level %q is invalid (use debug, info, warn, or error)", c.Server.LogLevel)
	}

	if addr := strings.TrimSpace(c.Server.MetricsAddr); addr != "" {
		if _, err := net.ResolveTCPAddr("tcp", addr); err != nil {
			return fmt.Errorf("invalid server.metrics_addr %q: %w", addr, err)
		}
		c.Server.MetricsAddr = addr
	}

	// Validate alert channels
	channelMap := make(map[string]bool)
	for i := range c.AlertChannels {
		ch := &c.AlertChannels[i]
		ch.Name = strings.TrimSpace(ch.Name)
		if ch.Name == "" {
			return fmt.Errorf("alert_channels[%d]: name cannot be empty", i)
		}
		if channelMap[ch.Name] {
			return fmt.Errorf("duplicate alert channel name: %q", ch.Name)
		}
		channelMap[ch.Name] = true

		providers := 0
		if ch.Telegram != nil {
			providers++
		}
		if ch.RestAPI != nil {
			providers++
		}
		if ch.Email != nil {
			providers++
		}
		if providers != 1 {
			return fmt.Errorf("channel %q: exactly one notifier type (telegram, rest_api, or email) must be configured", ch.Name)
		}

		if ch.Telegram != nil && ch.Telegram.Enabled {
			if strings.TrimSpace(ch.Telegram.BotToken) == "" {
				return fmt.Errorf("channel %q: telegram bot_token is required when enabled", ch.Name)
			}
			if strings.TrimSpace(ch.Telegram.ChatID) == "" {
				return fmt.Errorf("channel %q: telegram chat_id is required when enabled", ch.Name)
			}
		}

		if ch.RestAPI != nil && ch.RestAPI.Enabled {
			endpoint := strings.TrimSpace(ch.RestAPI.Endpoint)
			if endpoint == "" {
				return fmt.Errorf("channel %q: rest_api endpoint is required when enabled", ch.Name)
			}
			parsedEndpoint, err := url.ParseRequestURI(endpoint)
			if err != nil || (parsedEndpoint.Scheme != "http" && parsedEndpoint.Scheme != "https") || parsedEndpoint.Host == "" {
				return fmt.Errorf("channel %q: invalid rest_api endpoint URL %q", ch.Name, endpoint)
			}

			method := strings.ToUpper(strings.TrimSpace(ch.RestAPI.Method))
			if method == "" {
				method = http.MethodPost
			}
			if _, err := http.NewRequest(method, endpoint, nil); err != nil {
				return fmt.Errorf("channel %q: invalid rest_api method %q: %w", ch.Name, ch.RestAPI.Method, err)
			}
			ch.RestAPI.Endpoint = endpoint
			ch.RestAPI.Method = method

			for key, value := range ch.RestAPI.Headers {
				if strings.TrimSpace(key) == "" {
					return fmt.Errorf("channel %q: rest_api header name cannot be empty", ch.Name)
				}
				if strings.ContainsAny(key, "\r\n") || strings.ContainsAny(value, "\r\n") {
					return fmt.Errorf("channel %q: rest_api headers must not contain CR/LF", ch.Name)
				}
			}
		}

		if ch.Email != nil && ch.Email.Enabled {
			if strings.TrimSpace(ch.Email.SMTPHost) == "" {
				return fmt.Errorf("channel %q: email smtp_host is required when enabled", ch.Name)
			}
			if ch.Email.SMTPPort <= 0 {
				ch.Email.SMTPPort = 587
			}
			if ch.Email.SMTPPort > 65535 {
				return fmt.Errorf("channel %q: invalid email smtp_port %d", ch.Name, ch.Email.SMTPPort)
			}

			tlsMode := strings.ToLower(strings.TrimSpace(ch.Email.TLSMode))
			if tlsMode == "" {
				if ch.Email.SMTPPort == 465 {
					tlsMode = "implicit"
				} else {
					tlsMode = "starttls"
				}
			}
			switch tlsMode {
			case "starttls", "implicit", "none":
			default:
				return fmt.Errorf("channel %q: invalid email tls_mode %q (use starttls, implicit, or none)", ch.Name, ch.Email.TLSMode)
			}
			ch.Email.TLSMode = tlsMode

			ch.Email.From = strings.TrimSpace(ch.Email.From)
			if ch.Email.From == "" {
				return fmt.Errorf("channel %q: email from address is required when enabled", ch.Name)
			}
			if _, err := mail.ParseAddress(ch.Email.From); err != nil {
				return fmt.Errorf("channel %q: invalid email from address %q: %w", ch.Name, ch.Email.From, err)
			}
			if len(ch.Email.To) == 0 {
				return fmt.Errorf("channel %q: email to address list cannot be empty when enabled", ch.Name)
			}
			for j := range ch.Email.To {
				ch.Email.To[j] = strings.TrimSpace(ch.Email.To[j])
				if _, err := mail.ParseAddress(ch.Email.To[j]); err != nil {
					return fmt.Errorf("channel %q: invalid email to address %q: %w", ch.Name, ch.Email.To[j], err)
				}
			}
			if ch.Email.Username != "" && ch.Email.Password == "" {
				return fmt.Errorf("channel %q: email password is required when username is set", ch.Name)
			}
		}
	}

	// Validate defaults
	if strings.TrimSpace(c.Defaults.RetryInitialDelay) == "" {
		c.Defaults.RetryInitialDelay = "1m"
	}
	retryDelay, err := time.ParseDuration(c.Defaults.RetryInitialDelay)
	if err != nil {
		return fmt.Errorf("invalid defaults.retry_initial_delay %q: %w", c.Defaults.RetryInitialDelay, err)
	}
	if retryDelay <= 0 {
		return fmt.Errorf("defaults.retry_initial_delay must be greater than zero")
	}

	if c.Defaults.MaxRetries == nil {
		defaultRetries := 3
		c.Defaults.MaxRetries = &defaultRetries
	}
	if *c.Defaults.MaxRetries < 0 {
		return fmt.Errorf("defaults.max_retries cannot be negative")
	}

	if strings.TrimSpace(c.Defaults.AlertCooldown) == "" {
		c.Defaults.AlertCooldown = "30m"
	}
	cooldown, err := time.ParseDuration(c.Defaults.AlertCooldown)
	if err != nil {
		return fmt.Errorf("invalid defaults.alert_cooldown %q: %w", c.Defaults.AlertCooldown, err)
	}
	if cooldown < 0 {
		return fmt.Errorf("defaults.alert_cooldown cannot be negative")
	}

	// Validate endpoints
	if len(c.Endpoints) == 0 {
		return fmt.Errorf("at least one endpoint must be configured")
	}

	endpointNames := make(map[string]bool)
	for i := range c.Endpoints {
		ep := &c.Endpoints[i]
		ep.Name = strings.TrimSpace(ep.Name)
		if ep.Name == "" {
			return fmt.Errorf("endpoints[%d]: name cannot be empty", i)
		}
		if endpointNames[ep.Name] {
			return fmt.Errorf("duplicate endpoint name: %q", ep.Name)
		}
		endpointNames[ep.Name] = true

		ep.Type = strings.ToLower(strings.TrimSpace(ep.Type))
		switch ep.Type {
		case "", "http", "https", "ssh", "coturn", "stun", "turn":
		default:
			return fmt.Errorf("endpoint %q: unsupported type %q", ep.Name, ep.Type)
		}

		if ep.IsSSH() {
			if ep.URL != "" && strings.Contains(ep.URL, "://") && !hasSchemePrefix(ep.URL, "ssh://") {
				return fmt.Errorf("endpoint %q: ssh endpoint has incompatible url %q", ep.Name, ep.URL)
			}
			host := ep.GetHost()
			if host == "" {
				return fmt.Errorf("endpoint %q: ssh host or ip cannot be empty", ep.Name)
			}
			port, err := ep.resolvePort(22)
			if err != nil {
				return fmt.Errorf("endpoint %q: invalid ssh port: %w", ep.Name, err)
			}
			ep.Host = host
			ep.Port = port
			ep.Type = "ssh"
			ep.URL = fmt.Sprintf("ssh://%s", net.JoinHostPort(host, strconv.Itoa(port)))
			// SSH liveness is reported with a synthetic 200 status by ProbeSSH.
			ep.ExpectedStatus = 200
		} else if ep.IsCoturn() {
			if ep.URL != "" && strings.Contains(ep.URL, "://") && !hasSchemePrefix(ep.URL, "stun://", "turn://", "coturn://") {
				return fmt.Errorf("endpoint %q: coturn endpoint has incompatible url %q", ep.Name, ep.URL)
			}
			host := ep.GetHost()
			if host == "" {
				return fmt.Errorf("endpoint %q: coturn host or ip cannot be empty", ep.Name)
			}
			port, err := ep.resolvePort(3478)
			if err != nil {
				return fmt.Errorf("endpoint %q: invalid coturn port: %w", ep.Name, err)
			}
			transport := strings.ToLower(strings.TrimSpace(ep.Transport))
			if transport == "" && ep.URL != "" {
				clean := strings.ToLower(ep.URL)
				if idx := strings.Index(clean, "?"); idx != -1 {
					q := clean[idx+1:]
					if strings.Contains(q, "transport=tcp") {
						transport = "tcp"
					}
				}
			}
			if transport == "" {
				transport = "udp"
			}
			if transport != "udp" && transport != "tcp" {
				return fmt.Errorf("endpoint %q: invalid coturn transport %q (must be udp or tcp)", ep.Name, ep.Transport)
			}
			ep.Host = host
			ep.Port = port
			ep.Transport = transport
			ep.Type = "coturn"
			ep.URL = fmt.Sprintf("stun://%s?transport=%s", net.JoinHostPort(host, strconv.Itoa(port)), transport)
			// Coturn liveness is reported with a synthetic 200 status by ProbeCoturn.
			ep.ExpectedStatus = 200
		} else {
			ep.URL = strings.TrimSpace(ep.URL)
			if ep.URL == "" {
				return fmt.Errorf("endpoint %q: url cannot be empty", ep.Name)
			}
			parsedURL, err := url.ParseRequestURI(ep.URL)
			if err != nil || (parsedURL.Scheme != "http" && parsedURL.Scheme != "https") || parsedURL.Host == "" {
				return fmt.Errorf("endpoint %q: invalid http/https url %q", ep.Name, ep.URL)
			}
			if ep.ExpectedStatus == 0 {
				ep.ExpectedStatus = 200
			}
			if ep.ExpectedStatus < 100 || ep.ExpectedStatus > 599 {
				return fmt.Errorf("endpoint %q: invalid expected_status %d", ep.Name, ep.ExpectedStatus)
			}
		}

		interval, err := time.ParseDuration(ep.Interval)
		if err != nil {
			return fmt.Errorf("endpoint %q: invalid interval %q: %w", ep.Name, ep.Interval, err)
		}
		if interval <= 0 {
			return fmt.Errorf("endpoint %q: interval must be greater than zero", ep.Name)
		}
		timeout, err := time.ParseDuration(ep.Timeout)
		if err != nil {
			return fmt.Errorf("endpoint %q: invalid timeout %q: %w", ep.Name, ep.Timeout, err)
		}
		if timeout <= 0 {
			return fmt.Errorf("endpoint %q: timeout must be greater than zero", ep.Name)
		}

		if ep.RetryInitialDelay != nil {
			delay, err := time.ParseDuration(*ep.RetryInitialDelay)
			if err != nil {
				return fmt.Errorf("endpoint %q: invalid retry_initial_delay %q: %w", ep.Name, *ep.RetryInitialDelay, err)
			}
			if delay <= 0 {
				return fmt.Errorf("endpoint %q: retry_initial_delay must be greater than zero", ep.Name)
			}
		}

		if ep.MaxRetries != nil && *ep.MaxRetries < 0 {
			return fmt.Errorf("endpoint %q: max_retries cannot be negative", ep.Name)
		}

		if ep.AlertCooldown != nil {
			cooldown, err := time.ParseDuration(*ep.AlertCooldown)
			if err != nil {
				return fmt.Errorf("endpoint %q: invalid alert_cooldown %q: %w", ep.Name, *ep.AlertCooldown, err)
			}
			if cooldown < 0 {
				return fmt.Errorf("endpoint %q: alert_cooldown cannot be negative", ep.Name)
			}
		}

		// Ensure referenced alert channels are configured and not repeated.
		endpointChannels := make(map[string]bool)
		for j := range ep.AlertChannels {
			name := strings.TrimSpace(ep.AlertChannels[j].Name)
			if name == "" {
				return fmt.Errorf("endpoint %q: alert channel name cannot be empty", ep.Name)
			}
			if !channelMap[name] {
				return fmt.Errorf("endpoint %q references unknown alert channel %q", ep.Name, name)
			}
			if endpointChannels[name] {
				return fmt.Errorf("endpoint %q references alert channel %q more than once", ep.Name, name)
			}
			endpointChannels[name] = true
			ep.AlertChannels[j].Name = name
		}
	}

	return nil
}

// Helpers on EndpointConfig to resolve effective settings with fallback to defaults

func (ep *EndpointConfig) GetInterval() time.Duration {
	d, _ := time.ParseDuration(ep.Interval)
	return d
}

func (ep *EndpointConfig) GetTimeout() time.Duration {
	d, _ := time.ParseDuration(ep.Timeout)
	return d
}

func (ep *EndpointConfig) GetRetryInitialDelay(def DefaultsConfig) time.Duration {
	if ep.RetryInitialDelay != nil && *ep.RetryInitialDelay != "" {
		if d, err := time.ParseDuration(*ep.RetryInitialDelay); err == nil {
			return d
		}
	}
	d, _ := time.ParseDuration(def.RetryInitialDelay)
	return d
}

func (ep *EndpointConfig) GetMaxRetries(def DefaultsConfig) int {
	if ep.MaxRetries != nil {
		return *ep.MaxRetries
	}
	if def.MaxRetries != nil {
		return *def.MaxRetries
	}
	return 3
}

func (ep *EndpointConfig) GetAlertCooldown(def DefaultsConfig) time.Duration {
	if ep.AlertCooldown != nil && *ep.AlertCooldown != "" {
		if d, err := time.ParseDuration(*ep.AlertCooldown); err == nil {
			return d
		}
	}
	d, _ := time.ParseDuration(def.AlertCooldown)
	return d
}

func (ep *EndpointConfig) GetChannelNames() []string {
	names := make([]string, 0, len(ep.AlertChannels))
	for _, ch := range ep.AlertChannels {
		names = append(names, ch.Name)
	}
	return names
}

// IsSSH checks whether this endpoint is an SSH server target.
func (ep *EndpointConfig) IsSSH() bool {
	t := strings.ToLower(strings.TrimSpace(ep.Type))
	if t != "" {
		return t == "ssh"
	}
	return hasSchemePrefix(ep.URL, "ssh://", "ssh:")
}

// IsCoturn checks whether this endpoint is a STUN/TURN (coturn) target.
func (ep *EndpointConfig) IsCoturn() bool {
	// SSH endpoints commonly use the same host/port fields as Coturn, so the
	// generic host+port fallback below must never claim them.
	if ep.IsSSH() {
		return false
	}

	t := strings.ToLower(strings.TrimSpace(ep.Type))
	if t != "" {
		return t == "coturn" || t == "stun" || t == "turn"
	}
	if hasSchemePrefix(ep.URL, "stun://", "turn://", "coturn://", "stun:", "turn:", "coturn:") {
		return true
	}
	if (ep.Host != "" || ep.IP != "") && ep.Port > 0 && !hasSchemePrefix(ep.URL, "http:", "https:") {
		return true
	}
	return false
}

func hasSchemePrefix(rawURL string, prefixes ...string) bool {
	u := strings.ToLower(strings.TrimSpace(rawURL))
	for _, prefix := range prefixes {
		if strings.HasPrefix(u, prefix) {
			return true
		}
	}
	return false
}

func stripTargetAuthority(raw string) string {
	clean := strings.TrimSpace(raw)
	lower := strings.ToLower(clean)
	for _, prefix := range []string{"stun://", "turn://", "coturn://", "ssh://", "stun:", "turn:", "coturn:", "ssh:"} {
		if strings.HasPrefix(lower, prefix) {
			clean = clean[len(prefix):]
			break
		}
	}
	if idx := strings.Index(clean, "?"); idx != -1 {
		clean = clean[:idx]
	}
	// Drop optional userinfo (ssh://user@host) and URL paths before splitting.
	if idx := strings.LastIndex(clean, "@"); idx != -1 {
		clean = clean[idx+1:]
	}
	if idx := strings.Index(clean, "/"); idx != -1 {
		clean = clean[:idx]
	}
	return clean
}

// resolvePort validates an explicit port or URL port and falls back to defaultPort.
func (ep *EndpointConfig) resolvePort(defaultPort int) (int, error) {
	if ep.Port < 0 || ep.Port > 65535 {
		return 0, fmt.Errorf("%d (must be between 1 and 65535)", ep.Port)
	}
	if ep.Port > 0 {
		return ep.Port, nil
	}
	if ep.URL != "" {
		clean := stripTargetAuthority(ep.URL)
		if _, pStr, err := net.SplitHostPort(clean); err == nil {
			p, convErr := strconv.Atoi(pStr)
			if convErr != nil || p <= 0 || p > 65535 {
				return 0, fmt.Errorf("%q in url %q", pStr, ep.URL)
			}
			return p, nil
		}
	}
	return defaultPort, nil
}

// GetHost returns the target hostname or IP address.
func (ep *EndpointConfig) GetHost() string {
	if strings.TrimSpace(ep.Host) != "" {
		return strings.TrimSpace(ep.Host)
	}
	if strings.TrimSpace(ep.IP) != "" {
		return strings.TrimSpace(ep.IP)
	}
	if ep.URL != "" {
		clean := stripTargetAuthority(ep.URL)
		if h, _, err := net.SplitHostPort(clean); err == nil {
			return h
		}
		return strings.Trim(clean, "[]")
	}
	return ""
}

// GetPort returns the target port, defaulting to 22 for SSH and 3478 otherwise.
func (ep *EndpointConfig) GetPort() int {
	defaultPort := 3478
	if ep.IsSSH() {
		defaultPort = 22
	}
	p, err := ep.resolvePort(defaultPort)
	if err != nil {
		return defaultPort
	}
	return p
}

// GetTransport returns "udp" or "tcp", defaulting to "udp".
func (ep *EndpointConfig) GetTransport() string {
	tr := strings.ToLower(strings.TrimSpace(ep.Transport))
	if tr != "" {
		return tr
	}
	if ep.URL != "" {
		clean := strings.ToLower(ep.URL)
		if idx := strings.Index(clean, "?"); idx != -1 {
			q := clean[idx+1:]
			if strings.Contains(q, "transport=tcp") {
				return "tcp"
			}
		}
	}
	return "udp"
}

// GetTargetAddress returns "host:port", properly handling IPv6 addresses.
func (ep *EndpointConfig) GetTargetAddress() string {
	return net.JoinHostPort(ep.GetHost(), strconv.Itoa(ep.GetPort()))
}
