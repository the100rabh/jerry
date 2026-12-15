package poller

import (
	"context"
	"fmt"
	"log/slog"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"

	"health-monitor/internal/config"
	"health-monitor/internal/metrics"
	"health-monitor/internal/notifier"
	"health-monitor/internal/storage"
)

// Engine manages concurrent endpoint polling and alert dispatching.
type Engine struct {
	cfg                  *config.Config
	db                   *storage.DB
	router               *notifier.Router
	logger               *slog.Logger
	metrics              *metrics.Registry
	workerPool           int
	networkAvailable     func(context.Context, time.Duration) bool
	networkOutage        atomic.Bool
	networkRetryInterval time.Duration

	// Track in-flight checks per endpoint to avoid overlapping executions
	inFlight sync.Map // map[string]*atomic.Bool

	// Schedulers and workers are tracked separately so shutdown can stop all
	// producers before closing the jobs channel.
	schedulerWG sync.WaitGroup
	workerWG    sync.WaitGroup
	networkWG   sync.WaitGroup
}

type checkJob struct {
	endpoint config.EndpointConfig
}

// NewEngine initializes a new polling engine.
func NewEngine(cfg *config.Config, db *storage.DB, router *notifier.Router, logger *slog.Logger) *Engine {
	if logger == nil {
		logger = slog.Default()
	}

	// Worker pool size: at least 2, up to 32 or 2x number of endpoints
	workers := len(cfg.Endpoints) * 2
	if workers < 2 {
		workers = 2
	}
	if workers > 32 {
		workers = 32
	}

	return &Engine{
		cfg:                  cfg,
		db:                   db,
		router:               router,
		logger:               logger,
		metrics:              metrics.New(),
		workerPool:           workers,
		networkAvailable:     IsNetworkAvailable,
		networkRetryInterval: time.Minute,
	}
}

// Metrics returns the registry populated by the polling engine.
func (e *Engine) Metrics() *metrics.Registry {
	return e.metrics
}

// Start launches the worker pool and schedules periodic endpoint checks.
// It blocks until ctx is canceled, then cleanly shuts down workers.
func (e *Engine) Start(ctx context.Context) error {
	e.logger.Info("Starting poller engine",
		"endpoints", len(e.cfg.Endpoints),
		"workers", e.workerPool,
	)

	jobs := make(chan checkJob, len(e.cfg.Endpoints)*2)

	// Launch worker pool
	for i := 1; i <= e.workerPool; i++ {
		e.workerWG.Add(1)
		go e.worker(ctx, i, jobs)
	}

	// Launch scheduler for each endpoint
	for _, ep := range e.cfg.Endpoints {
		e.inFlight.Store(ep.Name, &atomic.Bool{})
		e.schedulerWG.Add(1)
		go e.scheduleEndpoint(ctx, ep, jobs)
	}

	<-ctx.Done()
	e.logger.Info("Stopping poller engine, waiting for active workers to complete...")

	// Stop producers first; only then is it safe to close the jobs channel.
	e.schedulerWG.Wait()
	close(jobs)
	e.workerWG.Wait()
	e.networkWG.Wait()
	e.logger.Info("Poller engine stopped successfully")
	return nil
}

// scheduleEndpoint emits checks at the endpoint's configured interval.
func (e *Engine) scheduleEndpoint(ctx context.Context, ep config.EndpointConfig, jobs chan<- checkJob) {
	defer e.schedulerWG.Done()

	interval := ep.GetInterval()
	if interval <= 0 {
		interval = 30 * time.Second
	}

	// Initial immediate check
	e.tryEnqueue(ep, jobs)

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			e.tryEnqueue(ep, jobs)
		}
	}
}

func (e *Engine) tryEnqueue(ep config.EndpointConfig, jobs chan<- checkJob) {
	if e.networkOutage.Load() {
		e.logger.Debug("Network unavailable, skipping endpoint check", "endpoint", ep.Name)
		return
	}

	val, ok := e.inFlight.Load(ep.Name)
	if !ok {
		return
	}
	running := val.(*atomic.Bool)

	// If already in-flight (e.g. retrying), skip this tick to prevent pile-up
	if !running.CompareAndSwap(false, true) {
		e.logger.Debug("Check already in flight, skipping interval trigger", "endpoint", ep.Name)
		return
	}

	select {
	case jobs <- checkJob{endpoint: ep}:
	default:
		// Queue full; reset flag
		running.Store(false)
		e.logger.Warn("Job queue full, skipping check", "endpoint", ep.Name)
	}
}

// worker consumes check jobs and performs probing + alerting.
func (e *Engine) worker(ctx context.Context, id int, jobs <-chan checkJob) {
	defer e.workerWG.Done()

	for job := range jobs {
		e.runCheck(ctx, job.endpoint)
	}
}

// runCheck isolates one endpoint check so a panic cannot take down the daemon
// or leave the endpoint permanently marked as in flight.
func (e *Engine) runCheck(ctx context.Context, ep config.EndpointConfig) {
	defer func() {
		if val, ok := e.inFlight.Load(ep.Name); ok {
			val.(*atomic.Bool).Store(false)
		}
		if r := recover(); r != nil {
			e.logger.Error("Recovered from panic during endpoint check",
				"endpoint", ep.Name,
				"panic", r,
				"stack", string(debug.Stack()),
			)
		}
	}()

	e.processCheck(ctx, ep)
}

func (e *Engine) processCheck(ctx context.Context, ep config.EndpointConfig) {
	if e.networkOutage.Load() {
		e.logger.Debug("Network unavailable, skipping endpoint check",
			"endpoint", ep.Name,
			"url", ep.URL,
		)
		return
	}

	timeout := ep.GetTimeout()
	if timeout <= 0 {
		timeout = 10 * time.Second
	}

	maxRetries := ep.GetMaxRetries(e.cfg.Defaults)
	initialDelay := ep.GetRetryInitialDelay(e.cfg.Defaults)
	cooldown := ep.GetAlertCooldown(e.cfg.Defaults)

	e.logger.Debug("Executing health check",
		"endpoint", ep.Name,
		"url", ep.URL,
		"max_retries", maxRetries,
	)

	result := CheckWithRetry(
		ctx,
		ep.Name,
		ep.URL,
		timeout,
		ep.ExpectedStatus,
		maxRetries,
		initialDelay,
	)

	if e.networkOutage.Load() {
		return
	}

	if !result.IsHealthy {
		networkCheck := e.networkAvailable
		if networkCheck == nil {
			networkCheck = IsNetworkAvailable
		}
		if !networkCheck(ctx, timeout) {
			e.enterNetworkOutage(ctx, timeout)
			e.logger.Warn("Internet unavailable; pausing endpoint checks",
				"endpoint", ep.Name,
				"url", ep.URL,
				"network_probe", networkAvailabilityURL,
				"retry_interval", e.networkRetryInterval,
			)
			return
		}
	}

	e.metrics.RecordCheck(ep.Name, result.IsHealthy, time.Now().UTC())

	if result.IsHealthy {
		e.logger.Info("Endpoint healthy",
			"endpoint", ep.Name,
			"status_code", result.StatusCode,
			"latency", result.Latency.String(),
		)
	} else {
		errStr := "none"
		if result.Error != nil {
			errStr = result.Error.Error()
		}
		e.logger.Warn("Endpoint probe failed after retries",
			"endpoint", ep.Name,
			"status_code", result.StatusCode,
			"error", errStr,
		)
	}

	// Record the probe result and determine which channel deliveries are
	// outstanding. Delivery is tracked per channel, so only channels that
	// failed are retried on the next check.
	channels := ep.GetChannelNames()
	decision, err := e.db.Observe(ep.Name, channels, cooldown, result.IsHealthy)
	if err != nil {
		e.logger.Error("Failed to update/query endpoint state in db",
			"endpoint", ep.Name,
			"error", err,
		)
		return
	}

	if !decision.ShouldNotify || len(decision.Deliveries) == 0 {
		e.metrics.SetPendingDeliveries(ep.Name, 0)
		return
	}

	pendingDeliveries := len(decision.Deliveries)
	e.metrics.SetPendingDeliveries(ep.Name, pendingDeliveries)

	errStr := ""
	if result.Error != nil {
		errStr = result.Error.Error()
	}

	byStatus := make(map[string][]string)
	for _, delivery := range decision.Deliveries {
		byStatus[delivery.Status] = append(byStatus[delivery.Status], delivery.Channel)
	}

	for status, pendingChannels := range byStatus {
		alert := notifier.Alert{
			EndpointName: ep.Name,
			URL:          ep.URL,
			Status:       status,
			StatusCode:   result.StatusCode,
			Latency:      result.Latency,
			Error:        errStr,
			Timestamp:    time.Now().UTC(),
		}

		logAlert := e.logger.Info
		if status == "DOWN" {
			logAlert = e.logger.Warn
		}
		logAlert("Alert condition met, dispatching notification",
			"endpoint", ep.Name,
			"status", status,
			"channels", fmt.Sprintf("%v", pendingChannels),
			"cooldown", cooldown.String(),
		)

		results := e.router.Dispatch(ctx, pendingChannels, alert)
		for _, delivery := range results {
			if delivery.Err != nil {
				e.metrics.RecordAlert(delivery.Channel, status, delivery.Err)
				e.logger.Error("Failed dispatching alert to channel",
					"endpoint", ep.Name,
					"status", status,
					"channel", delivery.Channel,
					"error", delivery.Err,
				)
				if err := e.db.MarkChannelFailed(ep.Name, delivery.Channel, status, delivery.Err.Error()); err != nil {
					e.logger.Error("Failed to record channel delivery failure",
						"endpoint", ep.Name,
						"channel", delivery.Channel,
						"error", err,
					)
				}
				continue
			}

			e.metrics.RecordAlert(delivery.Channel, status, nil)
			if err := e.db.MarkChannelNotified(ep.Name, delivery.Channel, status, time.Now().UTC()); err != nil {
				e.logger.Error("Failed to record channel delivery",
					"endpoint", ep.Name,
					"channel", delivery.Channel,
					"status", status,
					"error", err,
				)
				continue
			}

			pendingDeliveries--
			e.logger.Info("Alert delivered to channel",
				"endpoint", ep.Name,
				"status", status,
				"channel", delivery.Channel,
			)
		}
	}

	e.metrics.SetPendingDeliveries(ep.Name, pendingDeliveries)
}

func (e *Engine) enterNetworkOutage(ctx context.Context, timeout time.Duration) {
	if !e.networkOutage.CompareAndSwap(false, true) {
		return
	}

	interval := e.networkRetryInterval
	if interval <= 0 {
		interval = time.Minute
	}

	e.networkWG.Add(1)
	go e.monitorNetwork(ctx, timeout, interval)
}

func (e *Engine) monitorNetwork(ctx context.Context, timeout, interval time.Duration) {
	defer e.networkWG.Done()

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			networkCheck := e.networkAvailable
			if networkCheck == nil {
				networkCheck = IsNetworkAvailable
			}
			if !networkCheck(ctx, timeout) {
				e.logger.Warn("Internet still unavailable; endpoint checks remain paused",
					"network_probe", networkAvailabilityURL,
					"retry_interval", interval,
				)
				continue
			}

			e.networkOutage.Store(false)
			e.logger.Info("Internet available; resuming endpoint checks",
				"network_probe", networkAvailabilityURL,
			)
			return
		}
	}
}
