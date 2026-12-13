// Package paymentwebhooks provides multi-provider payment webhook normalization
// (Polar, Stripe, LemonSqueezy, Paddle Classic & Paddle Billing), idempotent
// webhook event logging (in-memory and PostgreSQL pg_advisory_xact_lock),
// refund tombstones, a monotonic subscription state machine, and Laravel for Go
// package integration.
package paymentwebhooks

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
)

// Provider identifies a supported payment webhook provider.
type Provider string

const (
	ProviderPolar         Provider = "polar"
	ProviderStripe        Provider = "stripe"
	ProviderLemonSqueezy  Provider = "lemonsqueezy"
	ProviderPaddle        Provider = "paddle"
	ProviderPaddleClassic Provider = "paddle_classic"
	ProviderPaddleBilling Provider = "paddle_billing"
)

// ParseProvider parses a provider identifier (case-insensitive).
func ParseProvider(raw string) (Provider, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "polar":
		return ProviderPolar, nil
	case "stripe":
		return ProviderStripe, nil
	case "lemonsqueezy", "lemon_squeezy", "lemon-squeezy":
		return ProviderLemonSqueezy, nil
	case "paddle":
		return ProviderPaddle, nil
	case "paddle_classic", "paddle-classic":
		return ProviderPaddleClassic, nil
	case "paddle_billing", "paddle-billing":
		return ProviderPaddleBilling, nil
	default:
		return "", fmt.Errorf("%w: %q", ErrUnsupportedProvider, raw)
	}
}

// EventKind classifies a normalized payment webhook into a canonical domain event.
type EventKind string

const (
	KindPurchase                    EventKind = "purchase"
	KindRenewal                     EventKind = "renewal"
	KindRefund                      EventKind = "refund"
	KindPartialRefund               EventKind = "partial_refund"
	KindDispute                     EventKind = "dispute"
	KindSubscriptionCreated         EventKind = "subscription_created"
	KindSubscriptionUpdated         EventKind = "subscription_updated"
	KindSubscriptionCancelScheduled EventKind = "subscription_cancel_scheduled"
	KindSubscriptionCanceled        EventKind = "subscription_canceled"
	KindSubscriptionPaused          EventKind = "subscription_paused"
	KindSubscriptionResumed         EventKind = "subscription_resumed"
	KindSubscriptionExpired         EventKind = "subscription_expired"
	KindPaymentFailed               EventKind = "payment_failed"
	KindIgnored                     EventKind = "ignored"
)

// IsSubscriptionKind reports whether k is a subscription lifecycle event.
func (k EventKind) IsSubscriptionKind() bool {
	switch k {
	case KindSubscriptionCreated,
		KindSubscriptionUpdated,
		KindSubscriptionCancelScheduled,
		KindSubscriptionCanceled,
		KindSubscriptionPaused,
		KindSubscriptionResumed,
		KindSubscriptionExpired:
		return true
	default:
		return false
	}
}

// NormalizedEvent is the unified canonical representation of a webhook from
// Polar, Stripe, LemonSqueezy, Paddle Classic, or Paddle Billing.
type NormalizedEvent struct {
	Provider               Provider       `json:"provider"`
	EventID                string         `json:"event_id"`
	EventType              string         `json:"event_type"`
	Kind                   EventKind      `json:"kind"`
	OrderID                string         `json:"order_id,omitempty"`
	SubscriptionID         string         `json:"subscription_id,omitempty"`
	CustomerID             string         `json:"customer_id,omitempty"`
	CustomerEmail          string         `json:"customer_email,omitempty"`
	ProductID              string         `json:"product_id,omitempty"`
	AmountCents            int64          `json:"amount_cents"`
	RefundedCents          int64          `json:"refunded_cents,omitempty"`
	RefundID               string         `json:"refund_id,omitempty"`
	RefundAmountCumulative bool           `json:"refund_amount_cumulative,omitempty"`
	SettlementKey          string         `json:"settlement_key,omitempty"`
	Currency               string         `json:"currency,omitempty"`
	Status                 string         `json:"status,omitempty"`
	IsRecurring            bool           `json:"is_recurring,omitempty"`
	CancelAtPeriodEnd      bool           `json:"cancel_at_period_end,omitempty"`
	CurrentPeriodEnd       *time.Time     `json:"current_period_end,omitempty"`
	EndsAt                 *time.Time     `json:"ends_at,omitempty"`
	OccurredAt             time.Time      `json:"occurred_at"`
	ModifiedAt             *time.Time     `json:"modified_at,omitempty"`
	PaymentRefs            []string       `json:"payment_refs,omitempty"`
	Metadata               map[string]any `json:"metadata,omitempty"`
	RawPayload             []byte         `json:"raw_payload,omitempty"`
}

func cloneNormalizedEvent(in *NormalizedEvent) *NormalizedEvent {
	if in == nil {
		return nil
	}
	out := *in
	out.CurrentPeriodEnd = cloneTimePtr(in.CurrentPeriodEnd)
	out.EndsAt = cloneTimePtr(in.EndsAt)
	out.ModifiedAt = cloneTimePtr(in.ModifiedAt)
	if len(in.PaymentRefs) > 0 {
		out.PaymentRefs = append([]string(nil), in.PaymentRefs...)
	}
	if in.Metadata != nil {
		out.Metadata = make(map[string]any, len(in.Metadata))
		for k, v := range in.Metadata {
			out.Metadata[k] = v
		}
	}
	out.RawPayload = cloneBytes(in.RawPayload)
	return &out
}

func cloneTimePtr(t *time.Time) *time.Time {
	if t == nil {
		return nil
	}
	cp := *t
	return &cp
}

// EffectiveTimestamp returns ModifiedAt when present, otherwise OccurredAt.
func (e *NormalizedEvent) EffectiveTimestamp() time.Time {
	if e == nil {
		return time.Time{}
	}
	if e.ModifiedAt != nil && !e.ModifiedAt.IsZero() {
		return e.ModifiedAt.UTC()
	}
	if !e.OccurredAt.IsZero() {
		return e.OccurredAt.UTC()
	}
	return time.Time{}
}

// AllOrderRefs returns OrderID plus all unique non-empty PaymentRefs.
func (e *NormalizedEvent) AllOrderRefs() []string {
	if e == nil {
		return nil
	}
	return uniqueNonEmpty(append([]string{e.OrderID}, e.PaymentRefs...)...)
}

// EventStatus represents the idempotency processing status of a WebhookEventLog row.
type EventStatus string

const (
	EventStatusProcessing EventStatus = "processing"
	EventStatusProcessed  EventStatus = "processed"
	EventStatusFailed     EventStatus = "failed"
)

// DefaultProcessingLease is the default lease duration for in-flight webhook claims.
// If a worker crashes without finalizing an event, another worker may reclaim it once expired.
const DefaultProcessingLease = 5 * time.Minute

// WebhookEventLog records an incoming webhook delivery for idempotency and auditability.
type WebhookEventLog struct {
	ID             string      `json:"id"`
	Provider       Provider    `json:"provider"`
	EventID        string      `json:"event_id"`
	EventType      string      `json:"event_type"`
	Kind           EventKind   `json:"kind"`
	OrderID        string      `json:"order_id,omitempty"`
	SubscriptionID string      `json:"subscription_id,omitempty"`
	Status         EventStatus `json:"status"`
	PayloadHash    string      `json:"payload_hash,omitempty"`
	RawPayload     []byte      `json:"raw_payload,omitempty"`
	Error          string      `json:"error,omitempty"`
	Attempts       int         `json:"attempts"`
	LeaseToken     string      `json:"lease_token,omitempty"`
	LeaseExpiresAt *time.Time  `json:"lease_expires_at,omitempty"`
	CreatedAt      time.Time   `json:"created_at"`
	UpdatedAt      time.Time   `json:"updated_at"`
	ProcessedAt    *time.Time  `json:"processed_at,omitempty"`
}

// AcquireResult describes the outcome of EventLogStore.Acquire.
type AcquireResult struct {
	Acquired   bool
	Duplicate  bool
	InProgress bool
	Collision  bool
	LeaseToken string
	Existing   *WebhookEventLog
}

// PartialRefundRecord tracks one partial refund event applied to an order.
type PartialRefundRecord struct {
	EventID    string    `json:"event_id"`
	RefundID   string    `json:"refund_id,omitempty"`
	Amount     int64     `json:"amount"`
	Cumulative bool      `json:"cumulative,omitempty"`
	Currency   string    `json:"currency,omitempty"`
	Reason     string    `json:"reason,omitempty"`
	OccurredAt time.Time `json:"occurred_at"`
}

// RefundTombstone tracks full and partial refunds for an order (and all cross-referenced
// payment IDs such as charge, payment_intent, invoice, or checkout session IDs) so late
// or out-of-order purchase webhooks never resurrect revoked access.
type RefundTombstone struct {
	Provider      Provider              `json:"provider"`
	OrderID       string                `json:"order_id"`
	Refs          []string              `json:"refs,omitempty"`
	EventID       string                `json:"event_id,omitempty"`
	RefundID      string                `json:"refund_id,omitempty"`
	Full          bool                  `json:"full"`
	Cumulative    bool                  `json:"cumulative,omitempty"`
	RefundedCents int64                 `json:"refunded_cents"`
	TotalCents    int64                 `json:"total_cents,omitempty"`
	Currency      string                `json:"currency,omitempty"`
	Reason        string                `json:"reason,omitempty"`
	OccurredAt    time.Time             `json:"occurred_at"`
	RecordedAt    time.Time             `json:"recorded_at"`
	PartialEvents []PartialRefundRecord `json:"partial_events,omitempty"`
}

// EventLogStore persists webhook idempotency logs, refund tombstones, and monotonic
// subscription state snapshots. Both MemoryStore and PostgresStore implement it.
type EventLogStore interface {
	// Acquire atomically claims (event.Provider, event.EventID) for processing.
	// - New or previously failed event -> Acquired=true, status transitions to "processing".
	// - Already processed event -> Duplicate=true.
	// - Currently in-flight event -> InProgress=true.
	// - Same (provider, eventID) with conflicting eventType or payload hash -> Collision=true and ErrEventCollision.
	Acquire(ctx context.Context, event *NormalizedEvent) (AcquireResult, error)

	// MarkProcessed marks the claimed event as successfully processed.
	MarkProcessed(ctx context.Context, provider Provider, eventID string) error

	// MarkFailed records a processing error and releases the event for provider retry.
	MarkFailed(ctx context.Context, provider Provider, eventID string, cause error) error

	// IsRefunded checks whether orderID or any of refs matches a recorded refund tombstone.
	// The bool return is true ONLY when a full refund/revocation tombstone exists (blocking resurrection).
	// When only partial refunds exist, returns (false, tombstone, nil) so callers can inspect cumulative refunds.
	IsRefunded(ctx context.Context, provider Provider, orderID string, refs ...string) (bool, *RefundTombstone, error)

	// RecordRefundTombstone persists or merges a full or partial refund tombstone.
	// Partial refunds accumulate cumulatively (deduped by EventID) and automatically
	// upgrade to Full=true if RefundedCents >= TotalCents (when TotalCents > 0) or if Full is set.
	RecordRefundTombstone(ctx context.Context, tombstone RefundTombstone) (*RefundTombstone, error)

	// GetSubscriptionState retrieves the current monotonic subscription state record, or (nil, nil) if absent.
	GetSubscriptionState(ctx context.Context, provider Provider, subscriptionID string) (*SubscriptionRecord, error)

	// SaveSubscriptionState persists an updated monotonic subscription state record.
	SaveSubscriptionState(ctx context.Context, provider Provider, subscriptionID string, record SubscriptionRecord) error
}

// LeaseEventLogStore is an optional extension of EventLogStore that enforces
// attempt-specific lease ownership tokens when finalizing in-flight webhook events.
type LeaseEventLogStore interface {
	EventLogStore
	MarkProcessedWithLease(ctx context.Context, provider Provider, eventID, leaseToken string) error
	MarkFailedWithLease(ctx context.Context, provider Provider, eventID, leaseToken string, cause error) error
}

// AtomicSubscriptionStore is an optional extension of EventLogStore that executes
// subscription state read, transition evaluation, and persistence atomically under
// store-level concurrency control (e.g. PostgreSQL advisory lock).
type AtomicSubscriptionStore interface {
	EventLogStore
	TransitionSubscriptionState(
		ctx context.Context,
		provider Provider,
		subscriptionID string,
		tr SubscriptionTransition,
		policy StateMachinePolicy,
	) (prev *SubscriptionRecord, next SubscriptionRecord, applied bool, reason string, err error)
}

// SettlementDedupStore is an optional extension of EventLogStore that deduplicates
// checkout payment settlements across distinct provider webhook event IDs
// (e.g. Stripe checkout.session.completed vs checkout.session.async_payment_succeeded).
type SettlementDedupStore interface {
	EventLogStore
	IsSettled(ctx context.Context, provider Provider, settlementKey string) (bool, error)
	MarkSettled(ctx context.Context, provider Provider, settlementKey, eventID string) error
}

// Sentinel errors returned across normalization, verification, storage, and processing.
var (
	ErrUnsupportedProvider = errors.New("paymentwebhooks: unsupported payment provider")
	ErrInvalidPayload      = errors.New("paymentwebhooks: invalid webhook payload")
	ErrMissingEventID      = errors.New("paymentwebhooks: missing webhook event ID")
	ErrEventCollision      = errors.New("paymentwebhooks: webhook event ID collision with different event type or payload")
	ErrEventInProgress     = errors.New("paymentwebhooks: webhook event is currently being processed")
	ErrEventNotFound       = errors.New("paymentwebhooks: webhook event log not found")
	ErrLeaseLost           = errors.New("paymentwebhooks: webhook processing lease lost")
	ErrReentrantEntityLock = errors.New("paymentwebhooks: reentrant processing on already-locked entity")
	ErrVerificationFailed  = errors.New("paymentwebhooks: webhook signature verification failed")
	ErrWebhookDisabled     = errors.New("paymentwebhooks: webhook processing is disabled")
)

// HashPayload computes a canonical SHA-256 hex digest of raw webhook bytes.
// For JSON payloads, key ordering and whitespace differences are canonicalized
// so semantically identical retries produce the same digest.
func HashPayload(raw []byte) string {
	if len(raw) == 0 {
		return ""
	}
	var canonical any
	if err := json.Unmarshal(raw, &canonical); err == nil {
		if encoded, err := json.Marshal(canonical); err == nil {
			sum := sha256.Sum256(encoded)
			return hex.EncodeToString(sum[:])
		}
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func uniqueNonEmpty(vals ...string) []string {
	seen := make(map[string]struct{}, len(vals))
	out := make([]string, 0, len(vals))
	for _, v := range vals {
		t := strings.TrimSpace(v)
		if t == "" {
			continue
		}
		if _, dup := seen[t]; dup {
			continue
		}
		seen[t] = struct{}{}
		out = append(out, t)
	}
	return out
}
