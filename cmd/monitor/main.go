package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"health-monitor/internal/config"
	"health-monitor/internal/notifier"
	"health-monitor/internal/poller"
	"health-monitor/internal/storage"
)

func main() {
	var configPath string
	flag.StringVar(&configPath, "config", "", "Path to YAML configuration file")
	flag.Parse()

	if err := run(configPath); err != nil {
		slog.Error("Jerry Health Monitor stopped with error", "error", err)
		os.Exit(1)
	}
	slog.Info("Jerry Health Monitor stopped gracefully")
}

func run(configPath string) error {
	// Default config path detection: local vs container
	if configPath == "" {
		if _, err := os.Stat("configs/config.yaml"); err == nil {
			configPath = "configs/config.yaml"
		} else if _, err := os.Stat("/app/configs/config.yaml"); err == nil {
			configPath = "/app/configs/config.yaml"
		} else {
			configPath = "configs/config.yaml"
		}
	}

	// Initial bootstrap logger
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelInfo,
	}))

	logger.Info("Starting Jerry Health Monitor Daemon", "config", configPath)

	// Load and validate declarative configuration
	cfg, err := config.Load(configPath)
	if err != nil {
		return fmt.Errorf("loading configuration: %w", err)
	}

	// Reconfigure logger according to config log_level
	var logLevel slog.Level
	switch strings.ToLower(cfg.Server.LogLevel) {
	case "debug":
		logLevel = slog.LevelDebug
	case "warn", "warning":
		logLevel = slog.LevelWarn
	case "error":
		logLevel = slog.LevelError
	default:
		logLevel = slog.LevelInfo
	}
	logger = slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{
		Level: logLevel,
	}))
	slog.SetDefault(logger)

	logger.Info("Configuration loaded successfully",
		"endpoints", len(cfg.Endpoints),
		"alert_channels", len(cfg.AlertChannels),
		"db_path", cfg.Server.DBPath,
	)

	// Initialize SQLite persistent state store
	db, err := storage.NewDB(cfg.Server.DBPath)
	if err != nil {
		return fmt.Errorf("initializing SQLite state store: %w", err)
	}
	defer func() {
		if err := db.Close(); err != nil {
			logger.Error("Error closing state store", "error", err)
		}
	}()

	// Initialize Alert Router & Channels
	router := notifier.NewRouter()
	for _, ch := range cfg.AlertChannels {
		if ch.Telegram != nil && ch.Telegram.Enabled {
			router.Register(notifier.NewTelegramNotifier(
				ch.Name,
				ch.Telegram.BotToken,
				ch.Telegram.ChatID,
			))
			logger.Info("Registered Telegram alert channel", "name", ch.Name, "chat_id", ch.Telegram.ChatID)
		}

		if ch.RestAPI != nil && ch.RestAPI.Enabled {
			router.Register(notifier.NewWebhookNotifier(
				ch.Name,
				ch.RestAPI.Endpoint,
				ch.RestAPI.Method,
				ch.RestAPI.Headers,
			))
			logger.Info("Registered RestAPI alert channel", "name", ch.Name, "endpoint", ch.RestAPI.Endpoint)
		}

		if ch.Email != nil && ch.Email.Enabled {
			smtpNotifier := notifier.NewSMTPNotifier(
				ch.Name,
				ch.Email.SMTPHost,
				ch.Email.SMTPPort,
				ch.Email.Username,
				ch.Email.Password,
				ch.Email.From,
				ch.Email.To,
			)
			smtpNotifier.SetTLSMode(ch.Email.TLSMode)
			router.Register(smtpNotifier)
			logger.Info("Registered Email alert channel", "name", ch.Name, "host", ch.Email.SMTPHost, "from", ch.Email.From, "tls_mode", ch.Email.TLSMode)
		}
	}

	// Setup context listening for termination signals
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM, syscall.SIGINT)
	defer cancel()

	// Initialize and run poller engine
	engine := poller.NewEngine(cfg, db, router, logger)

	// Optionally expose Prometheus-compatible metrics over HTTP.
	var metricsServer *http.Server
	metricsErrCh := make(chan error, 1)
	shutdownMetrics := func() {
		if metricsServer == nil {
			return
		}
		shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer shutdownCancel()
		if err := metricsServer.Shutdown(shutdownCtx); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("Failed to shut down metrics server", "error", err)
		}
	}
	defer shutdownMetrics()

	if addr := cfg.Server.MetricsAddr; addr != "" {
		metricsServer = &http.Server{
			Addr:              addr,
			Handler:           engine.Metrics().Handler(),
			ReadHeaderTimeout: 5 * time.Second,
			IdleTimeout:       60 * time.Second,
		}
		go func() {
			logger.Info("Starting metrics server", "addr", addr)
			if err := metricsServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				metricsErrCh <- fmt.Errorf("metrics server: %w", err)
			}
		}()
	}

	errCh := make(chan error, 1)
	go func() {
		errCh <- engine.Start(ctx)
	}()

	select {
	case <-ctx.Done():
		logger.Info("Received termination signal, shutting down Jerry Health Monitor...")
		shutdownMetrics()
		if err := <-errCh; err != nil && !errors.Is(err, context.Canceled) {
			return fmt.Errorf("shutting down poller engine: %w", err)
		}
		return nil
	case err := <-errCh:
		if err != nil {
			return fmt.Errorf("poller engine stopped: %w", err)
		}
		return nil
	case err := <-metricsErrCh:
		// Stop the engine before returning so its workers and DB close cleanly.
		cancel()
		if engineErr := <-errCh; engineErr != nil && !errors.Is(engineErr, context.Canceled) {
			logger.Error("Poller engine stopped with error", "error", engineErr)
		}
		return err
	}
}
