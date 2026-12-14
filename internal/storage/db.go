package storage

import (
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	_ "modernc.org/sqlite" // Pure Go SQLite driver
)

// EndpointState represents the persisted health status of an endpoint.
type EndpointState struct {
	EndpointName        string
	IsHealthy           bool
	LastChecked         time.Time
	LastAlerted         *time.Time
	ConsecutiveFailures int
	LastNotifiedStatus  string
}

// ChannelState describes the delivery state of one endpoint/channel pair.
type ChannelState struct {
	EndpointName  string
	ChannelName   string
	LastStatus    string
	PendingStatus string
	LastNotified  *time.Time
	Attempts      int
	LastError     string
}

// Delivery is a single pending channel notification.
type Delivery struct {
	Channel string
	Status  string // "DOWN" or "RESOLVED"
}

// AlertDecision describes the state transition observed for an endpoint and
// the channel deliveries that are still outstanding for it.
type AlertDecision struct {
	ShouldNotify        bool
	Status              string // "DOWN" or "RESOLVED"
	Deliveries          []Delivery
	PreviousHealthy     bool
	CurrentHealthy      bool
	ConsecutiveFailures int
}

type channelRecord struct {
	lastStatus    string
	pendingStatus string
}

// DB wraps an embedded SQLite database connection.
type DB struct {
	conn *sql.DB
	mu   sync.Mutex
}

const createEndpointStatesTable = `
CREATE TABLE IF NOT EXISTS endpoint_states (
	endpoint_name TEXT PRIMARY KEY,
	is_healthy BOOLEAN,
	last_checked DATETIME,
	last_alerted DATETIME,
	consecutive_failures INTEGER,
	last_notified_status TEXT
);`

const createChannelStatesTable = `
CREATE TABLE IF NOT EXISTS channel_states (
	endpoint_name TEXT NOT NULL,
	channel_name TEXT NOT NULL,
	last_status TEXT NOT NULL DEFAULT '',
	pending_status TEXT NOT NULL DEFAULT '',
	last_notified DATETIME,
	attempts INTEGER NOT NULL DEFAULT 0,
	last_error TEXT NOT NULL DEFAULT '',
	PRIMARY KEY (endpoint_name, channel_name)
);`

// NewDB initializes the SQLite database at dbPath and creates necessary tables.
func NewDB(dbPath string) (*DB, error) {
	// Ensure directory exists
	dir := filepath.Dir(dbPath)
	if dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0755); err != nil {
			return nil, fmt.Errorf("creating db directory: %w", err)
		}
	}

	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		return nil, fmt.Errorf("opening sqlite database: %w", err)
	}

	// SQLite concurrency configuration to prevent locking issues
	db.SetMaxOpenConns(1)

	for _, pragma := range []string{
		`PRAGMA journal_mode=WAL;`,
		`PRAGMA busy_timeout=5000;`,
		`PRAGMA synchronous=NORMAL;`,
	} {
		if _, err := db.Exec(pragma); err != nil {
			db.Close()
			return nil, fmt.Errorf("configuring sqlite: %w", err)
		}
	}

	for _, query := range []string{
		createEndpointStatesTable,
		createChannelStatesTable,
		`CREATE INDEX IF NOT EXISTS idx_channel_states_endpoint ON channel_states(endpoint_name);`,
	} {
		if _, err := db.Exec(query); err != nil {
			db.Close()
			return nil, fmt.Errorf("executing schema migration: %w", err)
		}
	}

	if err := ensureColumn(db, "endpoint_states", "last_notified_status", "TEXT"); err != nil {
		db.Close()
		return nil, fmt.Errorf("migrating endpoint_states: %w", err)
	}

	return &DB{conn: db}, nil
}

// ensureColumn adds a column to an existing table if it does not already exist.
func ensureColumn(db *sql.DB, table, column, definition string) error {
	rows, err := db.Query(fmt.Sprintf("PRAGMA table_info(%s)", table))
	if err != nil {
		return err
	}

	found := false
	for rows.Next() {
		var cid, notNull, pk int
		var name, typ string
		var defaultValue sql.NullString
		if err := rows.Scan(&cid, &name, &typ, &notNull, &defaultValue, &pk); err != nil {
			rows.Close()
			return err
		}
		if name == column {
			found = true
			break
		}
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return err
	}
	if err := rows.Close(); err != nil {
		return err
	}
	if found {
		return nil
	}

	_, err = db.Exec(fmt.Sprintf("ALTER TABLE %s ADD COLUMN %s %s", table, column, definition))
	return err
}

// Observe records the result of a health check and reports which channel
// deliveries are outstanding. Per-channel delivery is marked separately with
// MarkChannelNotified, so a channel that failed while others succeeded is
// retried on the next check without re-sending to channels that succeeded.
func (db *DB) Observe(endpointName string, channels []string, cooldown time.Duration, isHealthy bool) (AlertDecision, error) {
	channels = dedupeChannels(channels)

	db.mu.Lock()
	defer db.mu.Unlock()

	now := time.Now().UTC()

	tx, err := db.conn.Begin()
	if err != nil {
		return AlertDecision{}, fmt.Errorf("beginning endpoint state transaction: %w", err)
	}
	defer tx.Rollback()

	var previousHealthy bool
	var lastAlerted sql.NullTime
	var failures int
	var notifiedStatus sql.NullString

	row := tx.QueryRow(`
		SELECT is_healthy, last_alerted, consecutive_failures, last_notified_status
		FROM endpoint_states
		WHERE endpoint_name = ?`, endpointName)
	err = row.Scan(&previousHealthy, &lastAlerted, &failures, &notifiedStatus)

	exists := true
	if err == sql.ErrNoRows {
		exists = false
		previousHealthy = true
		failures = 0
	} else if err != nil {
		return AlertDecision{}, fmt.Errorf("querying endpoint state: %w", err)
	}

	channelStates, err := loadChannelStates(tx, endpointName)
	if err != nil {
		return AlertDecision{}, err
	}

	// Drop delivery state for channels that are no longer configured, so a
	// removed channel cannot block RESOLVED status forever.
	configured := make(map[string]struct{}, len(channels))
	for _, channel := range channels {
		configured[channel] = struct{}{}
	}
	for channel := range channelStates {
		if _, ok := configured[channel]; ok {
			continue
		}
		if _, err := tx.Exec(`
			DELETE FROM channel_states
			WHERE endpoint_name = ? AND channel_name = ?`, endpointName, channel); err != nil {
			return AlertDecision{}, fmt.Errorf("removing stale channel state %q: %w", channel, err)
		}
		delete(channelStates, channel)
	}

	decision := AlertDecision{
		PreviousHealthy: previousHealthy,
		CurrentHealthy:  isHealthy,
	}

	if isHealthy {
		decision.Status = "RESOLVED"
		decision.ConsecutiveFailures = 0

		for _, channel := range channels {
			state := channelStates[channel]
			switch {
			case state.pendingStatus == "RESOLVED":
				// Keep retrying a recovery notification that was not delivered.
			case state.lastStatus == "DOWN":
				// A DOWN alert reached this channel, so it is owed a recovery.
				state.pendingStatus = "RESOLVED"
			case state.pendingStatus == "DOWN":
				// The endpoint recovered before this channel ever received the
				// DOWN alert. Cancel it instead of sending a lone RESOLVED.
				state.pendingStatus = ""
			}
			channelStates[channel] = state
			if state.pendingStatus == "RESOLVED" {
				decision.Deliveries = append(decision.Deliveries, Delivery{
					Channel: channel,
					Status:  "RESOLVED",
				})
			}
		}

		_, err = tx.Exec(`
			INSERT INTO endpoint_states(endpoint_name, is_healthy, last_checked, last_alerted, consecutive_failures)
			VALUES(?, 1, ?, NULL, 0)
			ON CONFLICT(endpoint_name) DO UPDATE SET
				is_healthy=1,
				last_checked=?,
				last_alerted=NULL,
				consecutive_failures=0;`,
			endpointName, now, now)
	} else {
		failures++
		decision.Status = "DOWN"
		decision.ConsecutiveFailures = failures

		// A new DOWN event starts on the first failure, after recovery, or
		// once the repeat-alert cooldown elapses. Otherwise only channels that
		// still owe a delivery from the current event are retried.
		newEvent := !exists ||
			previousHealthy ||
			notifiedStatus.String != "DOWN" ||
			!lastAlerted.Valid ||
			now.Sub(lastAlerted.Time) >= cooldown

		for _, channel := range channels {
			state, known := channelStates[channel]
			// A channel added after a delivered DOWN should receive the
			// current outage even if the repeat-alert cooldown is active.
			if newEvent || !known || state.pendingStatus == "RESOLVED" {
				state.pendingStatus = "DOWN"
			}
			channelStates[channel] = state
			if state.pendingStatus == "DOWN" {
				decision.Deliveries = append(decision.Deliveries, Delivery{
					Channel: channel,
					Status:  "DOWN",
				})
			}
		}

		_, err = tx.Exec(`
			INSERT INTO endpoint_states(endpoint_name, is_healthy, last_checked, last_alerted, consecutive_failures)
			VALUES(?, 0, ?, NULL, ?)
			ON CONFLICT(endpoint_name) DO UPDATE SET
				is_healthy=0,
				last_checked=?,
				consecutive_failures=?;`,
			endpointName, now, failures, now, failures)
	}
	if err != nil {
		return AlertDecision{}, fmt.Errorf("updating endpoint state: %w", err)
	}

	for _, channel := range channels {
		state := channelStates[channel]
		if _, err := tx.Exec(`
			INSERT INTO channel_states(endpoint_name, channel_name, pending_status)
			VALUES(?, ?, ?)
			ON CONFLICT(endpoint_name, channel_name) DO UPDATE SET
				pending_status=excluded.pending_status;`,
			endpointName, channel, state.pendingStatus); err != nil {
			return AlertDecision{}, fmt.Errorf("updating channel state for %q: %w", channel, err)
		}
	}

	if err := tx.Commit(); err != nil {
		return AlertDecision{}, fmt.Errorf("committing endpoint state: %w", err)
	}

	decision.ShouldNotify = len(decision.Deliveries) > 0
	return decision, nil
}

// loadChannelStates returns the current per-channel delivery state for an endpoint.
func loadChannelStates(tx *sql.Tx, endpointName string) (map[string]channelRecord, error) {
	rows, err := tx.Query(`
		SELECT channel_name, last_status, pending_status
		FROM channel_states
		WHERE endpoint_name = ?`, endpointName)
	if err != nil {
		return nil, fmt.Errorf("querying channel states: %w", err)
	}
	defer rows.Close()

	states := make(map[string]channelRecord)
	for rows.Next() {
		var channel, lastStatus, pendingStatus string
		if err := rows.Scan(&channel, &lastStatus, &pendingStatus); err != nil {
			return nil, fmt.Errorf("scanning channel state: %w", err)
		}
		states[channel] = channelRecord{lastStatus: lastStatus, pendingStatus: pendingStatus}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterating channel states: %w", err)
	}
	return states, nil
}

// MarkChannelNotified records that one channel accepted the alert for the
// event. When all channels that owe a DOWN alert have accepted a RESOLVED
// alert, the endpoint's overall notification status advances to RESOLVED.
func (db *DB) MarkChannelNotified(endpointName, channel, status string, at time.Time) error {
	if status != "DOWN" && status != "RESOLVED" {
		return fmt.Errorf("invalid notification status %q", status)
	}
	if channel == "" {
		return fmt.Errorf("channel name must not be empty")
	}

	db.mu.Lock()
	defer db.mu.Unlock()

	tx, err := db.conn.Begin()
	if err != nil {
		return fmt.Errorf("beginning notification update: %w", err)
	}
	defer tx.Rollback()

	if _, err := tx.Exec(`
		INSERT INTO channel_states(endpoint_name, channel_name, last_status, pending_status, last_notified, attempts, last_error)
		VALUES(?, ?, ?, '', ?, 0, '')
		ON CONFLICT(endpoint_name, channel_name) DO UPDATE SET
			last_status=excluded.last_status,
			pending_status=CASE
				WHEN channel_states.pending_status=excluded.last_status THEN ''
				ELSE channel_states.pending_status
			END,
			last_notified=excluded.last_notified,
			attempts=0,
			last_error='';`,
		endpointName, channel, status, at.UTC()); err != nil {
		return fmt.Errorf("recording channel delivery: %w", err)
	}

	if status == "DOWN" {
		if _, err := tx.Exec(`
			UPDATE endpoint_states
			SET last_notified_status='DOWN', last_alerted=?
			WHERE endpoint_name=?`, at.UTC(), endpointName); err != nil {
			return fmt.Errorf("updating endpoint notification state: %w", err)
		}
	} else {
		var outstanding int
		if err := tx.QueryRow(`
			SELECT COUNT(*)
			FROM channel_states
			WHERE endpoint_name=?
			  AND (last_status='DOWN' OR pending_status!='')`,
			endpointName).Scan(&outstanding); err != nil {
			return fmt.Errorf("checking outstanding notifications: %w", err)
		}
		if outstanding == 0 {
			if _, err := tx.Exec(`
				UPDATE endpoint_states
				SET last_notified_status='RESOLVED'
				WHERE endpoint_name=?`, endpointName); err != nil {
				return fmt.Errorf("updating endpoint notification state: %w", err)
			}
		}
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("committing notification update: %w", err)
	}
	return nil
}

// MarkChannelFailed records a failed delivery attempt for observability and
// leaves the channel's pending status intact so the next check retries it.
func (db *DB) MarkChannelFailed(endpointName, channel, status, errorMessage string) error {
	if status != "DOWN" && status != "RESOLVED" {
		return fmt.Errorf("invalid notification status %q", status)
	}
	if channel == "" {
		return fmt.Errorf("channel name must not be empty")
	}

	db.mu.Lock()
	defer db.mu.Unlock()

	_, err := db.conn.Exec(`
		INSERT INTO channel_states(endpoint_name, channel_name, pending_status, attempts, last_error)
		VALUES(?, ?, ?, 1, ?)
		ON CONFLICT(endpoint_name, channel_name) DO UPDATE SET
			attempts=channel_states.attempts+1,
			last_error=excluded.last_error;`,
		endpointName, channel, status, errorMessage)
	if err != nil {
		return fmt.Errorf("recording failed delivery: %w", err)
	}
	return nil
}

// GetState returns the current recorded state for an endpoint.
func (db *DB) GetState(endpointName string) (*EndpointState, error) {
	db.mu.Lock()
	defer db.mu.Unlock()

	row := db.conn.QueryRow(`
		SELECT endpoint_name, is_healthy, last_checked, last_alerted, consecutive_failures,
		       COALESCE(last_notified_status, '')
		FROM endpoint_states
		WHERE endpoint_name = ?`, endpointName)
	var state EndpointState
	var lastAlerted sql.NullTime
	err := row.Scan(&state.EndpointName, &state.IsHealthy, &state.LastChecked, &lastAlerted,
		&state.ConsecutiveFailures, &state.LastNotifiedStatus)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if lastAlerted.Valid {
		state.LastAlerted = &lastAlerted.Time
	}
	return &state, nil
}

// GetChannelState returns the delivery state for one endpoint/channel pair.
func (db *DB) GetChannelState(endpointName, channelName string) (*ChannelState, error) {
	db.mu.Lock()
	defer db.mu.Unlock()

	row := db.conn.QueryRow(`
		SELECT endpoint_name, channel_name, last_status, pending_status, last_notified,
		       attempts, last_error
		FROM channel_states
		WHERE endpoint_name = ? AND channel_name = ?`, endpointName, channelName)

	var state ChannelState
	var lastNotified sql.NullTime
	err := row.Scan(&state.EndpointName, &state.ChannelName, &state.LastStatus, &state.PendingStatus,
		&lastNotified, &state.Attempts, &state.LastError)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if lastNotified.Valid {
		state.LastNotified = &lastNotified.Time
	}
	return &state, nil
}

func dedupeChannels(channels []string) []string {
	seen := make(map[string]struct{}, len(channels))
	result := make([]string, 0, len(channels))
	for _, channel := range channels {
		if channel == "" {
			continue
		}
		if _, ok := seen[channel]; ok {
			continue
		}
		seen[channel] = struct{}{}
		result = append(result, channel)
	}
	return result
}

// Close closes the underlying SQLite database connection.
func (db *DB) Close() error {
	db.mu.Lock()
	defer db.mu.Unlock()
	return db.conn.Close()
}
