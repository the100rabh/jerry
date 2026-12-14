// Package metrics provides a small, dependency-free registry that exposes
// Prometheus text-format metrics for the health monitor.
package metrics

import (
	"fmt"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

type checkKey struct {
	endpoint string
	result   string
}

type alertKey struct {
	channel string
	status  string
}

// Registry collects counters and gauges for checks and alert deliveries.
type Registry struct {
	mu sync.RWMutex

	checks        map[checkKey]uint64
	alertsOK      map[alertKey]uint64
	alertsFailed  map[alertKey]uint64
	healthy       map[string]bool
	lastCheck     map[string]time.Time
	pendingDelivs map[string]int
}

// New creates an empty metrics registry.
func New() *Registry {
	return &Registry{
		checks:        make(map[checkKey]uint64),
		alertsOK:      make(map[alertKey]uint64),
		alertsFailed:  make(map[alertKey]uint64),
		healthy:       make(map[string]bool),
		lastCheck:     make(map[string]time.Time),
		pendingDelivs: make(map[string]int),
	}
}

// RecordCheck records one health-check result.
func (r *Registry) RecordCheck(endpoint string, healthy bool, at time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()

	result := "failed"
	if healthy {
		result = "healthy"
	}
	r.checks[checkKey{endpoint: endpoint, result: result}]++
	r.healthy[endpoint] = healthy
	r.lastCheck[endpoint] = at.UTC()
}

// RecordAlert records one channel delivery attempt.
func (r *Registry) RecordAlert(channel, status string, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	key := alertKey{channel: channel, status: status}
	if err != nil {
		r.alertsFailed[key]++
		return
	}
	r.alertsOK[key]++
}

// SetPendingDeliveries records how many channel deliveries are still owed for
// an endpoint at the end of a check cycle.
func (r *Registry) SetPendingDeliveries(endpoint string, pending int) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if pending < 0 {
		pending = 0
	}
	r.pendingDelivs[endpoint] = pending
}

// Handler returns an HTTP handler that renders the registry in Prometheus
// text exposition format.
func (r *Registry) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(r.render()))
	})
}

func (r *Registry) render() string {
	r.mu.RLock()
	defer r.mu.RUnlock()

	var b strings.Builder

	b.WriteString("# HELP jerry_checks_total Health checks executed by endpoint and result.\n")
	b.WriteString("# TYPE jerry_checks_total counter\n")
	for _, key := range sortedCheckKeys(r.checks) {
		fmt.Fprintf(&b, "jerry_checks_total{endpoint=\"%s\",result=\"%s\"} %d\n",
			escapeLabel(key.endpoint), key.result, r.checks[key])
	}

	b.WriteString("# HELP jerry_endpoint_healthy Whether the most recent check succeeded (1) or failed (0).\n")
	b.WriteString("# TYPE jerry_endpoint_healthy gauge\n")
	for _, endpoint := range sortedStringKeys(r.healthy) {
		value := 0
		if r.healthy[endpoint] {
			value = 1
		}
		fmt.Fprintf(&b, "jerry_endpoint_healthy{endpoint=\"%s\"} %d\n", escapeLabel(endpoint), value)
	}

	b.WriteString("# HELP jerry_endpoint_last_check_timestamp_seconds Unix timestamp of the most recent check.\n")
	b.WriteString("# TYPE jerry_endpoint_last_check_timestamp_seconds gauge\n")
	for _, endpoint := range sortedTimeKeys(r.lastCheck) {
		fmt.Fprintf(&b, "jerry_endpoint_last_check_timestamp_seconds{endpoint=\"%s\"} %s\n",
			escapeLabel(endpoint), strconv.FormatFloat(float64(r.lastCheck[endpoint].UnixNano())/1e9, 'f', 3, 64))
	}

	b.WriteString("# HELP jerry_pending_deliveries Channel deliveries still awaiting acknowledgement.\n")
	b.WriteString("# TYPE jerry_pending_deliveries gauge\n")
	for _, endpoint := range sortedIntKeys(r.pendingDelivs) {
		fmt.Fprintf(&b, "jerry_pending_deliveries{endpoint=\"%s\"} %d\n",
			escapeLabel(endpoint), r.pendingDelivs[endpoint])
	}

	b.WriteString("# HELP jerry_alerts_delivered_total Alert deliveries accepted by a channel.\n")
	b.WriteString("# TYPE jerry_alerts_delivered_total counter\n")
	for _, key := range sortedAlertKeys(r.alertsOK) {
		fmt.Fprintf(&b, "jerry_alerts_delivered_total{channel=\"%s\",status=\"%s\"} %d\n",
			escapeLabel(key.channel), key.status, r.alertsOK[key])
	}

	b.WriteString("# HELP jerry_alerts_failed_total Alert delivery attempts rejected by a channel.\n")
	b.WriteString("# TYPE jerry_alerts_failed_total counter\n")
	for _, key := range sortedAlertKeys(r.alertsFailed) {
		fmt.Fprintf(&b, "jerry_alerts_failed_total{channel=\"%s\",status=\"%s\"} %d\n",
			escapeLabel(key.channel), key.status, r.alertsFailed[key])
	}

	return b.String()
}

func escapeLabel(value string) string {
	value = strings.ReplaceAll(value, `\`, `\\`)
	value = strings.ReplaceAll(value, "\n", `\n`)
	return strings.ReplaceAll(value, `"`, `\"`)
}

func sortedCheckKeys(m map[checkKey]uint64) []checkKey {
	keys := make([]checkKey, 0, len(m))
	for key := range m {
		keys = append(keys, key)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].endpoint == keys[j].endpoint {
			return keys[i].result < keys[j].result
		}
		return keys[i].endpoint < keys[j].endpoint
	})
	return keys
}

func sortedAlertKeys(m map[alertKey]uint64) []alertKey {
	keys := make([]alertKey, 0, len(m))
	for key := range m {
		keys = append(keys, key)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].channel == keys[j].channel {
			return keys[i].status < keys[j].status
		}
		return keys[i].channel < keys[j].channel
	})
	return keys
}

func sortedStringKeys(m map[string]bool) []string {
	keys := make([]string, 0, len(m))
	for key := range m {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

func sortedTimeKeys(m map[string]time.Time) []string {
	keys := make([]string, 0, len(m))
	for key := range m {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

func sortedIntKeys(m map[string]int) []string {
	keys := make([]string, 0, len(m))
	for key := range m {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}
