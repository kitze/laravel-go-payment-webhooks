package paymentwebhooks

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// DB is the minimal PostgreSQL execution interface satisfied directly by
// *pgxpool.Pool, *pgx.Conn, and test doubles.
type DB interface {
	Begin(ctx context.Context) (pgx.Tx, error)
	Exec(ctx context.Context, sql string, arguments ...any) (pgconn.CommandTag, error)
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

var (
	_ DB = (*pgxpool.Pool)(nil)
	_ DB = (*pgx.Conn)(nil)
)

var sqlIdentRe = regexp.MustCompile(`^[a-zA-Z_][a-zA-Z0-9_]*$`)

// LockScope defines a scoped PostgreSQL transactional advisory lock pair
// passed to pg_advisory_xact_lock(hashtext(Namespace), hashtext(Key)).
type LockScope struct {
	Namespace string
	Key       string
}

// PostgresStore is a PostgreSQL (pgx/v5) implementation of EventLogStore using
// transactional pg_advisory_xact_lock serialization per provider+event/order/subscription key.
type PostgresStore struct {
	db              DB
	lockNamespace   string
	eventsTable     string
	tombstonesTable string
	subsTable       string
	now             func() time.Time
}

// PostgresOption configures a PostgresStore.
type PostgresOption func(*PostgresStore)

// WithLockNamespace sets the advisory lock namespace prefix (default "paymentwebhooks").
func WithLockNamespace(ns string) PostgresOption {
	return func(s *PostgresStore) {
		if trimmed := strings.TrimSpace(ns); trimmed != "" {
			s.lockNamespace = trimmed
		}
	}
}

// WithTablePrefix prefixes the default table names (e.g. "billing_" -> "billing_webhook_event_logs").
func WithTablePrefix(prefix string) PostgresOption {
	return func(s *PostgresStore) {
		p := strings.TrimSpace(prefix)
		if p != "" && sqlIdentRe.MatchString(p+"x") {
			s.eventsTable = p + "webhook_event_logs"
			s.tombstonesTable = p + "webhook_refund_tombstones"
			s.subsTable = p + "webhook_subscription_states"
		}
	}
}

// WithTableNames explicitly overrides the three PostgreSQL table names.
// Invalid SQL identifiers are ignored to prevent SQL injection.
func WithTableNames(eventsTable, tombstonesTable, subsTable string) PostgresOption {
	return func(s *PostgresStore) {
		if sqlIdentRe.MatchString(eventsTable) {
			s.eventsTable = eventsTable
		}
		if sqlIdentRe.MatchString(tombstonesTable) {
			s.tombstonesTable = tombstonesTable
		}
		if sqlIdentRe.MatchString(subsTable) {
			s.subsTable = subsTable
		}
	}
}

// WithPostgresClock injects a deterministic clock into PostgresStore.
func WithPostgresClock(fn func() time.Time) PostgresOption {
	return func(s *PostgresStore) {
		if fn != nil {
			s.now = fn
		}
	}
}

// NewPostgresStore creates a pgx/v5-backed EventLogStore.
func NewPostgresStore(db DB, opts ...PostgresOption) *PostgresStore {
	s := &PostgresStore{
		db:              db,
		lockNamespace:   "paymentwebhooks",
		eventsTable:     "webhook_event_logs",
		tombstonesTable: "webhook_refund_tombstones",
		subsTable:       "webhook_subscription_states",
		now:             func() time.Time { return time.Now().UTC() },
	}
	for _, opt := range opts {
		if opt != nil {
			opt(s)
		}
	}
	return s
}

func (s *PostgresStore) nowUTC() time.Time {
	if s.now != nil {
		return s.now().UTC()
	}
	return time.Now().UTC()
}

// SchemaSQL returns idempotent PostgreSQL DDL creating the webhook_event_logs,
// webhook_refund_tombstones, and webhook_subscription_states tables and indexes.
func (s *PostgresStore) SchemaSQL() string {
	return fmt.Sprintf(`
CREATE TABLE IF NOT EXISTS %s (
	id TEXT PRIMARY KEY,
	provider TEXT NOT NULL,
	event_id TEXT NOT NULL,
	event_type TEXT NOT NULL,
	kind TEXT NOT NULL,
	order_id TEXT NOT NULL DEFAULT '',
	subscription_id TEXT NOT NULL DEFAULT '',
	status TEXT NOT NULL,
	payload_hash TEXT NOT NULL DEFAULT '',
	raw_payload BYTEA,
	error TEXT NOT NULL DEFAULT '',
	attempts INTEGER NOT NULL DEFAULT 1,
	created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
	updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
	processed_at TIMESTAMPTZ,
	UNIQUE (provider, event_id)
);

CREATE INDEX IF NOT EXISTS %s_status_idx ON %s (provider, status, updated_at);

CREATE TABLE IF NOT EXISTS %s (
	provider TEXT NOT NULL,
	order_id TEXT NOT NULL,
	refs TEXT[] NOT NULL DEFAULT ARRAY[]::TEXT[],
	event_id TEXT NOT NULL DEFAULT '',
	is_full BOOLEAN NOT NULL DEFAULT FALSE,
	refunded_cents BIGINT NOT NULL DEFAULT 0,
	total_cents BIGINT NOT NULL DEFAULT 0,
	currency TEXT NOT NULL DEFAULT '',
	reason TEXT NOT NULL DEFAULT '',
	occurred_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
	recorded_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
	partial_events JSONB NOT NULL DEFAULT '[]'::JSONB,
	PRIMARY KEY (provider, order_id)
);

CREATE INDEX IF NOT EXISTS %s_refs_gin_idx ON %s USING GIN (refs);

CREATE TABLE IF NOT EXISTS %s (
	provider TEXT NOT NULL,
	subscription_id TEXT NOT NULL,
	state TEXT NOT NULL,
	changed_at TIMESTAMPTZ NOT NULL,
	modified_at TIMESTAMPTZ,
	event_id TEXT NOT NULL DEFAULT '',
	event_type TEXT NOT NULL DEFAULT '',
	rank INTEGER NOT NULL DEFAULT 0,
	restriction INTEGER NOT NULL DEFAULT 0,
	current_period_end TIMESTAMPTZ,
	ends_at TIMESTAMPTZ,
	legacy_baseline BOOLEAN NOT NULL DEFAULT FALSE,
	updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
	PRIMARY KEY (provider, subscription_id)
);
`,
		s.eventsTable, s.eventsTable, s.eventsTable,
		s.tombstonesTable, s.tombstonesTable, s.tombstonesTable,
		s.subsTable,
	)
}

// EnsureSchema executes SchemaSQL against the configured PostgreSQL database.
func (s *PostgresStore) EnsureSchema(ctx context.Context) error {
	if s.db == nil {
		return errors.New("paymentwebhooks: postgres db is nil")
	}
	_, err := s.db.Exec(ctx, s.SchemaSQL())
	return err
}

// AdvisoryLockSQL is the PostgreSQL two-key transactional advisory lock statement.
const AdvisoryLockSQL = `SELECT pg_advisory_xact_lock(hashtext($1), hashtext($2))`

// LockKeyTx acquires a scoped PostgreSQL transactional advisory lock on tx.
func (s *PostgresStore) LockKeyTx(ctx context.Context, tx pgx.Tx, scope, key string) error {
	_, err := tx.Exec(ctx, AdvisoryLockSQL, s.lockNamespace+":"+scope, key)
	return err
}

// LockEventTx acquires the transactional advisory lock for (provider, eventID).
func (s *PostgresStore) LockEventTx(ctx context.Context, tx pgx.Tx, provider Provider, eventID string) error {
	return s.LockKeyTx(ctx, tx, "event", string(provider)+":"+strings.TrimSpace(eventID))
}

// LockOrderTx acquires the transactional advisory lock for (provider, orderID).
func (s *PostgresStore) LockOrderTx(ctx context.Context, tx pgx.Tx, provider Provider, orderID string) error {
	return s.LockKeyTx(ctx, tx, "order", string(provider)+":"+strings.TrimSpace(orderID))
}

// LockSubscriptionTx acquires the transactional advisory lock for (provider, subscriptionID).
func (s *PostgresStore) LockSubscriptionTx(ctx context.Context, tx pgx.Tx, provider Provider, subscriptionID string) error {
	return s.LockKeyTx(ctx, tx, "subscription", string(provider)+":"+strings.TrimSpace(subscriptionID))
}

// WithScopedTx opens a transaction, acquires all provided LockScopes in order
// via pg_advisory_xact_lock, runs fn(tx), and commits on nil error (rolling back otherwise).
func (s *PostgresStore) WithScopedTx(ctx context.Context, locks []LockScope, fn func(tx pgx.Tx) error) error {
	if s.db == nil {
		return errors.New("paymentwebhooks: postgres db is nil")
	}
	tx, err := s.db.Begin(ctx)
	if err != nil {
		return err
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback(ctx)
		}
	}()

	for _, lk := range locks {
		if err := s.LockKeyTx(ctx, tx, lk.Namespace, lk.Key); err != nil {
			return err
		}
	}
	if err := fn(tx); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return err
	}
	committed = true
	return nil
}

// Acquire atomically claims (event.Provider, event.EventID) under a scoped
// pg_advisory_xact_lock so concurrent duplicate deliveries serialize cleanly.
func (s *PostgresStore) Acquire(ctx context.Context, event *NormalizedEvent) (AcquireResult, error) {
	if event == nil || strings.TrimSpace(event.EventID) == "" {
		return AcquireResult{}, ErrMissingEventID
	}
	payloadHash := HashPayload(event.RawPayload)
	now := s.nowUTC()

	var result AcquireResult
	err := s.WithScopedTx(ctx, []LockScope{{
		Namespace: "event",
		Key:       string(event.Provider) + ":" + strings.TrimSpace(event.EventID),
	}}, func(tx pgx.Tx) error {
		var existing WebhookEventLog
		var statusStr, kindStr, provStr string
		selectSQL := fmt.Sprintf(`
			SELECT id, provider, event_id, event_type, kind, order_id, subscription_id,
			       status, payload_hash, error, attempts, created_at, updated_at, processed_at
			FROM %s
			WHERE provider = $1 AND event_id = $2
		`, s.eventsTable)
		rowErr := tx.QueryRow(ctx, selectSQL, string(event.Provider), event.EventID).Scan(
			&existing.ID, &provStr, &existing.EventID, &existing.EventType, &kindStr,
			&existing.OrderID, &existing.SubscriptionID, &statusStr, &existing.PayloadHash,
			&existing.Error, &existing.Attempts, &existing.CreatedAt, &existing.UpdatedAt, &existing.ProcessedAt,
		)
		if rowErr != nil && !errors.Is(rowErr, pgx.ErrNoRows) {
			return rowErr
		}

		if rowErr == nil {
			existing.Provider = Provider(provStr)
			existing.Kind = EventKind(kindStr)
			existing.Status = EventStatus(statusStr)

			if isEventCollision(existing.EventType, existing.PayloadHash, event.EventType, payloadHash) {
				result = AcquireResult{Collision: true, Existing: &existing}
				return ErrEventCollision
			}
			switch existing.Status {
			case EventStatusProcessed:
				result = AcquireResult{Duplicate: true, Existing: &existing}
				return nil
			case EventStatusProcessing:
				result = AcquireResult{InProgress: true, Existing: &existing}
				return nil
			case EventStatusFailed:
				updateSQL := fmt.Sprintf(`
					UPDATE %s
					SET status = $1, error = '', attempts = attempts + 1, updated_at = $2
					WHERE provider = $3 AND event_id = $4
				`, s.eventsTable)
				if _, err := tx.Exec(ctx, updateSQL, string(EventStatusProcessing), now, string(event.Provider), event.EventID); err != nil {
					return err
				}
				existing.Status = EventStatusProcessing
				existing.Error = ""
				existing.Attempts++
				existing.UpdatedAt = now
				result = AcquireResult{Acquired: true, Existing: &existing}
				return nil
			}
		}

		id := newRandomLogID()
		insertSQL := fmt.Sprintf(`
			INSERT INTO %s (
				id, provider, event_id, event_type, kind, order_id, subscription_id,
				status, payload_hash, raw_payload, error, attempts, created_at, updated_at
			) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, '', 1, $11, $11)
			ON CONFLICT (provider, event_id) DO NOTHING
		`, s.eventsTable)
		if _, err := tx.Exec(ctx, insertSQL,
			id, string(event.Provider), event.EventID, event.EventType, string(event.Kind),
			event.OrderID, event.SubscriptionID, string(EventStatusProcessing),
			payloadHash, event.RawPayload, now,
		); err != nil {
			return err
		}
		rec := WebhookEventLog{
			ID:             id,
			Provider:       event.Provider,
			EventID:        event.EventID,
			EventType:      event.EventType,
			Kind:           event.Kind,
			OrderID:        event.OrderID,
			SubscriptionID: event.SubscriptionID,
			Status:         EventStatusProcessing,
			PayloadHash:    payloadHash,
			RawPayload:     cloneBytes(event.RawPayload),
			Attempts:       1,
			CreatedAt:      now,
			UpdatedAt:      now,
		}
		result = AcquireResult{Acquired: true, Existing: &rec}
		return nil
	})
	return result, err
}

// MarkProcessed updates the webhook event log row to processed under an advisory lock.
func (s *PostgresStore) MarkProcessed(ctx context.Context, provider Provider, eventID string) error {
	now := s.nowUTC()
	return s.WithScopedTx(ctx, []LockScope{{
		Namespace: "event",
		Key:       string(provider) + ":" + strings.TrimSpace(eventID),
	}}, func(tx pgx.Tx) error {
		sql := fmt.Sprintf(`
			UPDATE %s
			SET status = $1, error = '', updated_at = $2, processed_at = $2
			WHERE provider = $3 AND event_id = $4
		`, s.eventsTable)
		_, err := tx.Exec(ctx, sql, string(EventStatusProcessed), now, string(provider), eventID)
		return err
	})
}

// MarkFailed updates the webhook event log row to failed so retries can re-acquire it.
func (s *PostgresStore) MarkFailed(ctx context.Context, provider Provider, eventID string, cause error) error {
	now := s.nowUTC()
	errMsg := ""
	if cause != nil {
		errMsg = cause.Error()
	}
	return s.WithScopedTx(ctx, []LockScope{{
		Namespace: "event",
		Key:       string(provider) + ":" + strings.TrimSpace(eventID),
	}}, func(tx pgx.Tx) error {
		sql := fmt.Sprintf(`
			UPDATE %s
			SET status = $1, error = $2, updated_at = $3
			WHERE provider = $4 AND event_id = $5
		`, s.eventsTable)
		_, err := tx.Exec(ctx, sql, string(EventStatusFailed), errMsg, now, string(provider), eventID)
		return err
	})
}

// IsRefunded checks whether orderID or any of refs matches a recorded tombstone.
func (s *PostgresStore) IsRefunded(ctx context.Context, provider Provider, orderID string, refs ...string) (bool, *RefundTombstone, error) {
	if s.db == nil {
		return false, nil, errors.New("paymentwebhooks: postgres db is nil")
	}
	candidates := uniqueNonEmpty(append([]string{orderID}, refs...)...)
	if len(candidates) == 0 {
		return false, nil, nil
	}
	querySQL := fmt.Sprintf(`
		SELECT provider, order_id, refs, event_id, is_full, refunded_cents, total_cents,
		       currency, reason, occurred_at, recorded_at, partial_events
		FROM %s
		WHERE provider = $1 AND (order_id = ANY($2::TEXT[]) OR refs && $2::TEXT[])
		ORDER BY is_full DESC, recorded_at DESC
		LIMIT 1
	`, s.tombstonesTable)

	tomb, err := scanTombstoneRow(s.db.QueryRow(ctx, querySQL, string(provider), candidates))
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil, nil
	}
	if err != nil {
		return false, nil, err
	}
	return tomb.Full, tomb, nil
}

// RecordRefundTombstone records or merges a refund tombstone transactionally under
// a scoped pg_advisory_xact_lock keyed by provider+orderID.
func (s *PostgresStore) RecordRefundTombstone(ctx context.Context, tombstone RefundTombstone) (*RefundTombstone, error) {
	allRefs := uniqueNonEmpty(append([]string{tombstone.OrderID}, tombstone.Refs...)...)
	if len(allRefs) == 0 {
		return nil, fmt.Errorf("%w: refund tombstone requires order_id or refs", ErrInvalidPayload)
	}
	if strings.TrimSpace(tombstone.OrderID) == "" {
		tombstone.OrderID = allRefs[0]
	}
	tombstone.Refs = allRefs
	now := s.nowUTC()
	if tombstone.RecordedAt.IsZero() {
		tombstone.RecordedAt = now
	}
	if tombstone.OccurredAt.IsZero() {
		tombstone.OccurredAt = now
	}

	var saved RefundTombstone
	err := s.WithScopedTx(ctx, []LockScope{{
		Namespace: "order",
		Key:       string(tombstone.Provider) + ":" + tombstone.OrderID,
	}}, func(tx pgx.Tx) error {
		selectSQL := fmt.Sprintf(`
			SELECT provider, order_id, refs, event_id, is_full, refunded_cents, total_cents,
			       currency, reason, occurred_at, recorded_at, partial_events
			FROM %s
			WHERE provider = $1 AND (order_id = ANY($2::TEXT[]) OR refs && $2::TEXT[])
			LIMIT 1
		`, s.tombstonesTable)
		existing, rowErr := scanTombstoneRow(tx.QueryRow(ctx, selectSQL, string(tombstone.Provider), allRefs))
		if rowErr != nil && !errors.Is(rowErr, pgx.ErrNoRows) {
			return rowErr
		}
		if errors.Is(rowErr, pgx.ErrNoRows) {
			existing = nil
		}

		merged := mergeTombstones(existing, tombstone)
		partialsJSON, err := json.Marshal(merged.PartialEvents)
		if err != nil {
			return err
		}
		if len(merged.PartialEvents) == 0 {
			partialsJSON = []byte("[]")
		}

		upsertSQL := fmt.Sprintf(`
			INSERT INTO %s (
				provider, order_id, refs, event_id, is_full, refunded_cents, total_cents,
				currency, reason, occurred_at, recorded_at, partial_events
			) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12::JSONB)
			ON CONFLICT (provider, order_id) DO UPDATE SET
				refs = EXCLUDED.refs,
				event_id = EXCLUDED.event_id,
				is_full = EXCLUDED.is_full,
				refunded_cents = EXCLUDED.refunded_cents,
				total_cents = EXCLUDED.total_cents,
				currency = EXCLUDED.currency,
				reason = EXCLUDED.reason,
				occurred_at = EXCLUDED.occurred_at,
				partial_events = EXCLUDED.partial_events
		`, s.tombstonesTable)
		if _, err := tx.Exec(ctx, upsertSQL,
			string(merged.Provider), merged.OrderID, merged.Refs, merged.EventID,
			merged.Full, merged.RefundedCents, merged.TotalCents, merged.Currency,
			merged.Reason, merged.OccurredAt, merged.RecordedAt, string(partialsJSON),
		); err != nil {
			return err
		}
		saved = merged
		return nil
	})
	if err != nil {
		return nil, err
	}
	return &saved, nil
}

// GetSubscriptionState loads the current monotonic SubscriptionRecord from PostgreSQL.
func (s *PostgresStore) GetSubscriptionState(ctx context.Context, provider Provider, subscriptionID string) (*SubscriptionRecord, error) {
	if s.db == nil {
		return nil, errors.New("paymentwebhooks: postgres db is nil")
	}
	if strings.TrimSpace(subscriptionID) == "" {
		return nil, nil
	}
	querySQL := fmt.Sprintf(`
		SELECT provider, subscription_id, state, changed_at, modified_at,
		       event_id, event_type, rank, restriction, current_period_end, ends_at, legacy_baseline
		FROM %s
		WHERE provider = $1 AND subscription_id = $2
	`, s.subsTable)
	var rec SubscriptionRecord
	var provStr, stateStr string
	err := s.db.QueryRow(ctx, querySQL, string(provider), subscriptionID).Scan(
		&provStr, &rec.SubscriptionID, &stateStr, &rec.ChangedAt, &rec.ModifiedAt,
		&rec.EventID, &rec.EventType, &rec.Rank, &rec.Restriction,
		&rec.CurrentPeriodEnd, &rec.EndsAt, &rec.LegacyBaseline,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	rec.Provider = Provider(provStr)
	rec.State = SubscriptionState(stateStr)
	return &rec, nil
}

// SaveSubscriptionState persists an updated SubscriptionRecord under a scoped
// pg_advisory_xact_lock keyed by provider+subscriptionID.
func (s *PostgresStore) SaveSubscriptionState(ctx context.Context, provider Provider, subscriptionID string, record SubscriptionRecord) error {
	if strings.TrimSpace(subscriptionID) == "" {
		return nil
	}
	now := s.nowUTC()
	return s.WithScopedTx(ctx, []LockScope{{
		Namespace: "subscription",
		Key:       string(provider) + ":" + strings.TrimSpace(subscriptionID),
	}}, func(tx pgx.Tx) error {
		upsertSQL := fmt.Sprintf(`
			INSERT INTO %s (
				provider, subscription_id, state, changed_at, modified_at,
				event_id, event_type, rank, restriction, current_period_end, ends_at, legacy_baseline, updated_at
			) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
			ON CONFLICT (provider, subscription_id) DO UPDATE SET
				state = EXCLUDED.state,
				changed_at = EXCLUDED.changed_at,
				modified_at = EXCLUDED.modified_at,
				event_id = EXCLUDED.event_id,
				event_type = EXCLUDED.event_type,
				rank = EXCLUDED.rank,
				restriction = EXCLUDED.restriction,
				current_period_end = EXCLUDED.current_period_end,
				ends_at = EXCLUDED.ends_at,
				legacy_baseline = EXCLUDED.legacy_baseline,
				updated_at = EXCLUDED.updated_at
		`, s.subsTable)
		_, err := tx.Exec(ctx, upsertSQL,
			string(provider), subscriptionID, string(record.State), record.ChangedAt.UTC(),
			record.ModifiedAt, record.EventID, record.EventType, record.Rank, record.Restriction,
			record.CurrentPeriodEnd, record.EndsAt, record.LegacyBaseline, now,
		)
		return err
	})
}

func scanTombstoneRow(row pgx.Row) (*RefundTombstone, error) {
	var t RefundTombstone
	var provStr string
	var partialsRaw []byte
	if err := row.Scan(
		&provStr, &t.OrderID, &t.Refs, &t.EventID, &t.Full, &t.RefundedCents,
		&t.TotalCents, &t.Currency, &t.Reason, &t.OccurredAt, &t.RecordedAt, &partialsRaw,
	); err != nil {
		return nil, err
	}
	t.Provider = Provider(provStr)
	if len(partialsRaw) > 0 {
		_ = json.Unmarshal(partialsRaw, &t.PartialEvents)
	}
	return &t, nil
}

func newRandomLogID() string {
	var b [12]byte
	_, _ = rand.Read(b[:])
	return "whl_" + hex.EncodeToString(b[:])
}
