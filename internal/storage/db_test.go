package storage

import (
	"database/sql"
	"path/filepath"
	"testing"
	"time"
)

func mustNewDB(t *testing.T, path string) *DB {
	t.Helper()
	db, err := NewDB(path)
	if err != nil {
		t.Fatalf("failed to create db: %v", err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Errorf("failed to close db: %v", err)
		}
	})
	return db
}

func deliveryStatuses(decision AlertDecision) map[string]string {
	result := make(map[string]string, len(decision.Deliveries))
	for _, delivery := range decision.Deliveries {
		result[delivery.Channel] = delivery.Status
	}
	return result
}

func TestStorageAlertDeduplication(t *testing.T) {
	db := mustNewDB(t, filepath.Join(t.TempDir(), "test.db"))

	const endpoint = "Payment Gateway"
	channels := []string{"Telegram", "Email"}
	cooldown := 1 * time.Hour

	// 1. Initial healthy check - no notification.
	decision, err := db.Observe(endpoint, channels, cooldown, true)
	if err != nil {
		t.Fatalf("unexpected error on healthy check: %v", err)
	}
	if decision.ShouldNotify || len(decision.Deliveries) != 0 {
		t.Errorf("expected no notification for a new healthy endpoint, got %+v", decision)
	}

	state, err := db.GetState(endpoint)
	if err != nil {
		t.Fatalf("failed to get state: %v", err)
	}
	if state == nil || !state.IsHealthy || state.ConsecutiveFailures != 0 {
		t.Errorf("expected healthy state with 0 failures, got %+v", state)
	}

	// 2. First failure - both channels owe a DOWN notification.
	decision, err = db.Observe(endpoint, channels, cooldown, false)
	if err != nil {
		t.Fatalf("unexpected error on failure check: %v", err)
	}
	if got := deliveryStatuses(decision); len(got) != 2 || got["Telegram"] != "DOWN" || got["Email"] != "DOWN" {
		t.Errorf("expected DOWN deliveries for both channels, got %+v", decision)
	}

	state, err = db.GetState(endpoint)
	if err != nil {
		t.Fatalf("failed to get state: %v", err)
	}
	if state.IsHealthy || state.ConsecutiveFailures != 1 || state.LastAlerted != nil {
		t.Errorf("expected unhealthy state with 1 failure and no delivered alert, got: %+v", state)
	}

	// Simulate successful delivery to both channels.
	now := time.Now().UTC()
	for _, channel := range channels {
		if err := db.MarkChannelNotified(endpoint, channel, "DOWN", now); err != nil {
			t.Fatalf("failed to mark channel notification: %v", err)
		}
	}
	state, err = db.GetState(endpoint)
	if err != nil {
		t.Fatalf("failed to get state: %v", err)
	}
	if state.LastAlerted == nil || state.LastNotifiedStatus != "DOWN" {
		t.Errorf("expected delivered DOWN notification to be recorded, got: %+v", state)
	}

	// 3. Second failure immediately after - cooldown suppresses the alert.
	decision, err = db.Observe(endpoint, channels, cooldown, false)
	if err != nil {
		t.Fatalf("unexpected error on repeat failure: %v", err)
	}
	if decision.ShouldNotify {
		t.Errorf("expected alert to be suppressed by cooldown, got %+v", decision)
	}

	state, err = db.GetState(endpoint)
	if err != nil {
		t.Fatalf("failed to get state: %v", err)
	}
	if state.ConsecutiveFailures != 2 {
		t.Errorf("expected consecutive failures to be 2, got %d", state.ConsecutiveFailures)
	}

	// 4. Repeated failure with zero cooldown - notification due again.
	decision, err = db.Observe(endpoint, channels, 0, false)
	if err != nil {
		t.Fatalf("unexpected error on elapsed cooldown: %v", err)
	}
	if got := deliveryStatuses(decision); len(got) != 2 {
		t.Errorf("expected DOWN notification after cooldown elapsed, got %+v", decision)
	}
	for _, channel := range channels {
		if err := db.MarkChannelNotified(endpoint, channel, "DOWN", time.Now().UTC()); err != nil {
			t.Fatalf("failed to mark notification: %v", err)
		}
	}

	// 5. Recovery - RESOLVED deliveries, then record delivery per channel.
	decision, err = db.Observe(endpoint, channels, cooldown, true)
	if err != nil {
		t.Fatalf("unexpected error on recovery: %v", err)
	}
	if got := deliveryStatuses(decision); len(got) != 2 || got["Telegram"] != "RESOLVED" || got["Email"] != "RESOLVED" {
		t.Errorf("expected RESOLVED notification decision, got %+v", decision)
	}

	state, err = db.GetState(endpoint)
	if err != nil {
		t.Fatalf("failed to get state: %v", err)
	}
	if !state.IsHealthy || state.ConsecutiveFailures != 0 {
		t.Errorf("expected state reset to healthy with 0 failures, got %+v", state)
	}
	if state.LastAlerted != nil {
		t.Errorf("expected DOWN cooldown timestamp to be cleared on recovery, got %v", state.LastAlerted)
	}
	if state.LastNotifiedStatus != "DOWN" {
		t.Errorf("expected last notified status to remain DOWN until RESOLVED is delivered, got %q", state.LastNotifiedStatus)
	}

	if err := db.MarkChannelNotified(endpoint, "Telegram", "RESOLVED", time.Now().UTC()); err != nil {
		t.Fatalf("failed to mark notification: %v", err)
	}
	state, err = db.GetState(endpoint)
	if err != nil {
		t.Fatalf("failed to get state: %v", err)
	}
	if state.LastNotifiedStatus != "DOWN" {
		t.Errorf("expected status to remain DOWN while a RESOLVED delivery is outstanding, got %q", state.LastNotifiedStatus)
	}

	// Only the channel still owing RESOLVED should be retried.
	decision, err = db.Observe(endpoint, channels, cooldown, true)
	if err != nil {
		t.Fatalf("unexpected error on recovery retry: %v", err)
	}
	if got := deliveryStatuses(decision); len(got) != 1 || got["Email"] != "RESOLVED" {
		t.Errorf("expected only Email to receive RESOLVED, got %+v", decision)
	}

	if err := db.MarkChannelNotified(endpoint, "Email", "RESOLVED", time.Now().UTC()); err != nil {
		t.Fatalf("failed to mark notification: %v", err)
	}
	state, err = db.GetState(endpoint)
	if err != nil {
		t.Fatalf("failed to get state: %v", err)
	}
	if state.LastNotifiedStatus != "RESOLVED" {
		t.Errorf("expected last notified status RESOLVED, got %q", state.LastNotifiedStatus)
	}

	// 6. New failure after recovery - alerts both channels again.
	decision, err = db.Observe(endpoint, channels, cooldown, false)
	if err != nil {
		t.Fatalf("unexpected error on reoccurring failure: %v", err)
	}
	if got := deliveryStatuses(decision); len(got) != 2 {
		t.Errorf("expected DOWN notification on new failure after recovery, got %+v", decision)
	}
}

func TestStorageRetriesOnlyFailedChannels(t *testing.T) {
	db := mustNewDB(t, filepath.Join(t.TempDir(), "test.db"))

	const endpoint = "Partial Delivery"
	channels := []string{"Telegram", "Email", "Webhook"}

	decision, err := db.Observe(endpoint, channels, time.Hour, false)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got := deliveryStatuses(decision); len(got) != 3 {
		t.Fatalf("expected three DOWN deliveries, got %+v", decision)
	}

	// Telegram and Webhook succeed; Email fails.
	if err := db.MarkChannelNotified(endpoint, "Telegram", "DOWN", time.Now().UTC()); err != nil {
		t.Fatalf("failed to mark Telegram: %v", err)
	}
	if err := db.MarkChannelFailed(endpoint, "Email", "DOWN", "smtp unavailable"); err != nil {
		t.Fatalf("failed to mark Email failure: %v", err)
	}
	if err := db.MarkChannelNotified(endpoint, "Webhook", "DOWN", time.Now().UTC()); err != nil {
		t.Fatalf("failed to mark Webhook: %v", err)
	}

	state, err := db.GetState(endpoint)
	if err != nil {
		t.Fatalf("failed to get state: %v", err)
	}
	if state.LastNotifiedStatus != "DOWN" || state.LastAlerted == nil {
		t.Errorf("expected the first successful delivery to advance endpoint state, got %+v", state)
	}

	emailState, err := db.GetChannelState(endpoint, "Email")
	if err != nil {
		t.Fatalf("failed to get email state: %v", err)
	}
	if emailState == nil || emailState.PendingStatus != "DOWN" || emailState.Attempts != 1 {
		t.Errorf("expected Email to remain pending with one failed attempt, got %+v", emailState)
	}

	// Even within the cooldown, only the failed channel is retried.
	decision, err = db.Observe(endpoint, channels, time.Hour, false)
	if err != nil {
		t.Fatalf("unexpected error on retry: %v", err)
	}
	if got := deliveryStatuses(decision); len(got) != 1 || got["Email"] != "DOWN" {
		t.Errorf("expected only Email to be retried, got %+v", decision)
	}

	if err := db.MarkChannelNotified(endpoint, "Email", "DOWN", time.Now().UTC()); err != nil {
		t.Fatalf("failed to mark Email: %v", err)
	}

	decision, err = db.Observe(endpoint, channels, time.Hour, false)
	if err != nil {
		t.Fatalf("unexpected error after all deliveries: %v", err)
	}
	if decision.ShouldNotify {
		t.Errorf("expected no retries after all channels delivered, got %+v", decision)
	}
}

func TestStorageRetriesUndeliveredDown(t *testing.T) {
	db := mustNewDB(t, filepath.Join(t.TempDir(), "test.db"))

	const endpoint = "Retry Down"
	channels := []string{"Telegram"}
	cooldown := 1 * time.Hour

	decision, err := db.Observe(endpoint, channels, cooldown, false)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got := deliveryStatuses(decision); got["Telegram"] != "DOWN" {
		t.Fatalf("expected initial DOWN delivery, got %+v", decision)
	}

	// Delivery failed, so no MarkChannelNotified call. Even though the
	// cooldown has not elapsed, the next check must retry the DOWN delivery.
	decision, err = db.Observe(endpoint, channels, cooldown, false)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got := deliveryStatuses(decision); got["Telegram"] != "DOWN" {
		t.Errorf("expected undelivered DOWN to be retried, got %+v", decision)
	}

	if err := db.MarkChannelNotified(endpoint, "Telegram", "DOWN", time.Now().UTC()); err != nil {
		t.Fatalf("failed to mark notification: %v", err)
	}
	decision, err = db.Observe(endpoint, channels, cooldown, false)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if decision.ShouldNotify {
		t.Errorf("expected cooldown to suppress delivered DOWN, got %+v", decision)
	}
}

func TestStorageRetriesUndeliveredResolved(t *testing.T) {
	db := mustNewDB(t, filepath.Join(t.TempDir(), "test.db"))

	const endpoint = "Retry Resolved"
	channels := []string{"Telegram"}
	cooldown := 1 * time.Hour

	if _, err := db.Observe(endpoint, channels, cooldown, true); err != nil {
		t.Fatalf("unexpected error on healthy baseline: %v", err)
	}

	decision, err := db.Observe(endpoint, channels, cooldown, false)
	if err != nil {
		t.Fatalf("unexpected error on failure: %v", err)
	}
	if got := deliveryStatuses(decision); got["Telegram"] != "DOWN" {
		t.Fatalf("expected DOWN delivery, got %+v", decision)
	}
	if err := db.MarkChannelNotified(endpoint, "Telegram", "DOWN", time.Now().UTC()); err != nil {
		t.Fatalf("failed to mark DOWN: %v", err)
	}

	// Recovery delivery fails; the next healthy check must retry RESOLVED.
	decision, err = db.Observe(endpoint, channels, cooldown, true)
	if err != nil {
		t.Fatalf("unexpected error on recovery: %v", err)
	}
	if got := deliveryStatuses(decision); got["Telegram"] != "RESOLVED" {
		t.Fatalf("expected RESOLVED delivery, got %+v", decision)
	}

	decision, err = db.Observe(endpoint, channels, cooldown, true)
	if err != nil {
		t.Fatalf("unexpected error on recovery retry: %v", err)
	}
	if got := deliveryStatuses(decision); got["Telegram"] != "RESOLVED" {
		t.Errorf("expected undelivered RESOLVED to be retried, got %+v", decision)
	}

	if err := db.MarkChannelNotified(endpoint, "Telegram", "RESOLVED", time.Now().UTC()); err != nil {
		t.Fatalf("failed to mark RESOLVED: %v", err)
	}
	decision, err = db.Observe(endpoint, channels, cooldown, true)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if decision.ShouldNotify {
		t.Errorf("expected delivered RESOLVED to stop notifications, got %+v", decision)
	}
}

func TestStorageDoesNotResolveBeforeDownDelivered(t *testing.T) {
	db := mustNewDB(t, filepath.Join(t.TempDir(), "test.db"))

	const endpoint = "Never Delivered"
	channels := []string{"Telegram"}

	decision, err := db.Observe(endpoint, channels, time.Hour, false)
	if err != nil {
		t.Fatalf("unexpected error on failure: %v", err)
	}
	if got := deliveryStatuses(decision); got["Telegram"] != "DOWN" {
		t.Fatalf("expected DOWN delivery, got %+v", decision)
	}

	// Recover without delivering DOWN: no RESOLVED should be emitted, and the
	// pending DOWN must be canceled.
	decision, err = db.Observe(endpoint, channels, time.Hour, true)
	if err != nil {
		t.Fatalf("unexpected error on recovery: %v", err)
	}
	if decision.ShouldNotify || len(decision.Deliveries) != 0 {
		t.Errorf("expected no RESOLVED for an undelivered DOWN, got %+v", decision)
	}

	channelState, err := db.GetChannelState(endpoint, "Telegram")
	if err != nil {
		t.Fatalf("failed to get channel state: %v", err)
	}
	if channelState == nil || channelState.PendingStatus != "" {
		t.Errorf("expected pending DOWN to be canceled, got %+v", channelState)
	}

	state, err := db.GetState(endpoint)
	if err != nil {
		t.Fatalf("failed to get state: %v", err)
	}
	if state.LastNotifiedStatus != "" {
		t.Errorf("expected no delivered notification status, got %q", state.LastNotifiedStatus)
	}
}

func TestStorageMigratesExistingSchema(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "legacy.db")

	raw, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("failed to open raw db: %v", err)
	}
	_, err = raw.Exec(`
		CREATE TABLE endpoint_states (
			endpoint_name TEXT PRIMARY KEY,
			is_healthy BOOLEAN,
			last_checked DATETIME,
			last_alerted DATETIME,
			consecutive_failures INTEGER
		);`)
	if err != nil {
		raw.Close()
		t.Fatalf("failed to create legacy schema: %v", err)
	}
	if err := raw.Close(); err != nil {
		t.Fatalf("failed to close raw db: %v", err)
	}

	db := mustNewDB(t, dbPath)

	decision, err := db.Observe("Legacy Endpoint", []string{"Telegram"}, time.Hour, false)
	if err != nil {
		t.Fatalf("observe failed after migration: %v", err)
	}
	if got := deliveryStatuses(decision); got["Telegram"] != "DOWN" {
		t.Errorf("expected DOWN delivery after migration, got %+v", decision)
	}
	if err := db.MarkChannelNotified("Legacy Endpoint", "Telegram", "DOWN", time.Now().UTC()); err != nil {
		t.Fatalf("mark notified failed after migration: %v", err)
	}
	state, err := db.GetState("Legacy Endpoint")
	if err != nil {
		t.Fatalf("get state failed after migration: %v", err)
	}
	if state.LastNotifiedStatus != "DOWN" {
		t.Errorf("expected DOWN notification after migration, got %+v", state)
	}
}

func TestStorageNewChannelReceivesCurrentOutage(t *testing.T) {
	db := mustNewDB(t, filepath.Join(t.TempDir(), "test.db"))

	const endpoint = "New Channel"
	cooldown := time.Hour

	decision, err := db.Observe(endpoint, []string{"Telegram"}, cooldown, false)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got := deliveryStatuses(decision); got["Telegram"] != "DOWN" {
		t.Fatalf("expected initial DOWN delivery, got %+v", decision)
	}
	if err := db.MarkChannelNotified(endpoint, "Telegram", "DOWN", time.Now().UTC()); err != nil {
		t.Fatalf("failed to mark Telegram: %v", err)
	}

	// A newly configured channel must receive the ongoing DOWN even though the
	// existing channel is inside its cooldown.
	decision, err = db.Observe(endpoint, []string{"Telegram", "Email"}, cooldown, false)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got := deliveryStatuses(decision); len(got) != 1 || got["Email"] != "DOWN" {
		t.Errorf("expected only the new Email channel to receive DOWN, got %+v", decision)
	}

	if err := db.MarkChannelNotified(endpoint, "Email", "DOWN", time.Now().UTC()); err != nil {
		t.Fatalf("failed to mark Email: %v", err)
	}
	decision, err = db.Observe(endpoint, []string{"Telegram", "Email"}, cooldown, false)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if decision.ShouldNotify {
		t.Errorf("expected no deliveries after both channels were notified, got %+v", decision)
	}
}
