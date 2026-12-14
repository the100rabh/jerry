package notifier

import (
	"context"
	"fmt"
	"sync"
	"time"
)

// Alert represents an incident or state change event dispatched to notifiers.
type Alert struct {
	EndpointName string        `json:"endpoint_name"`
	URL          string        `json:"url"`
	Status       string        `json:"status"` // e.g. "DOWN", "RESOLVED"
	StatusCode   int           `json:"status_code"`
	Latency      time.Duration `json:"latency"`
	Error        string        `json:"error"`
	Timestamp    time.Time     `json:"timestamp"`
}

// Notifier defines the interface implemented by each alerting channel.
type Notifier interface {
	Name() string
	Send(ctx context.Context, alert Alert) error
}

// DeliveryResult is the outcome of dispatching to one channel.
type DeliveryResult struct {
	Channel string
	Err     error
}

// Router dispatches alerts to registered notification channels.
type Router struct {
	mu        sync.RWMutex
	notifiers map[string]Notifier
}

// NewRouter creates an empty Notifier router.
func NewRouter() *Router {
	return &Router{
		notifiers: make(map[string]Notifier),
	}
}

// Register registers a notifier under its name.
func (r *Router) Register(n Notifier) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.notifiers[n.Name()] = n
}

// Get returns a registered notifier by name.
func (r *Router) Get(name string) (Notifier, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	n, ok := r.notifiers[name]
	return n, ok
}

// Dispatch concurrently routes the alert to all specified channels and
// returns one result per unique channel. Missing or failed channels are
// reported individually so callers can retry only the failed deliveries.
func (r *Router) Dispatch(ctx context.Context, channelNames []string, alert Alert) []DeliveryResult {
	names := dedupeNames(channelNames)
	results := make([]DeliveryResult, len(names))
	targets := make([]Notifier, 0, len(names))
	indices := make([]int, 0, len(names))

	r.mu.RLock()
	for i, name := range names {
		results[i] = DeliveryResult{Channel: name}
		if n, ok := r.notifiers[name]; ok {
			targets = append(targets, n)
			indices = append(indices, i)
		} else {
			results[i].Err = fmt.Errorf("channel %q is not registered or disabled", name)
		}
	}
	r.mu.RUnlock()

	var wg sync.WaitGroup
	for j, target := range targets {
		wg.Add(1)
		go func(index int, n Notifier) {
			defer wg.Done()

			// Use a bounded context for sending the notification.
			sendCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
			defer cancel()

			if err := n.Send(sendCtx, alert); err != nil {
				results[index].Err = fmt.Errorf("channel %q dispatch error: %w", n.Name(), err)
			}
		}(indices[j], target)
	}
	wg.Wait()

	return results
}

func dedupeNames(names []string) []string {
	seen := make(map[string]struct{}, len(names))
	result := make([]string, 0, len(names))
	for _, name := range names {
		if name == "" {
			continue
		}
		if _, ok := seen[name]; ok {
			continue
		}
		seen[name] = struct{}{}
		result = append(result, name)
	}
	return result
}
