package paymentwebhooks

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"go.laravel.com/web"
)

const (
	// DefaultTombstoneWindow caps how old a refund-before-purchase event may be
	// when recording a tombstone (0 disables the age check).
	DefaultTombstoneWindow = 7 * 24 * time.Hour
	// DefaultMaxBodyBytes limits HTTP webhook request bodies to 4 MiB.
	DefaultMaxBodyBytes int64 = 4 << 20
)

// Outcome classifies the result of processing a webhook event.
type Outcome string

const (
	OutcomeProcessed  Outcome = "processed"
	OutcomeDuplicate  Outcome = "duplicate"
	OutcomeInProgress Outcome = "in_progress"
	OutcomeTombstoned Outcome = "tombstoned"
	OutcomeStale      Outcome = "stale"
	OutcomeIgnored    Outcome = "ignored"
)

// Verifier optionally validates incoming webhook signatures for a provider
// before normalization and processing.
type Verifier func(ctx context.Context, headers http.Header, body []byte) error

// EventHandler is the user callback invoked for verified, deduplicated,
// non-tombstoned, non-stale normalized events.
type EventHandler func(ctx context.Context, event *NormalizedEvent, info ProcessInfo) error

// ProcessInfo delivers state-machine and tombstone context to EventHandler.
type ProcessInfo struct {
	Tombstone            *RefundTombstone
	PreviousSubscription *SubscriptionRecord
	Subscription         *SubscriptionRecord
	StateApplied         bool
	StateReason          string
}

// ProcessResult is returned by Processor.ProcessRaw and Processor.ProcessEvent.
type ProcessResult struct {
	Outcome              Outcome             `json:"outcome"`
	Event                *NormalizedEvent    `json:"event,omitempty"`
	Tombstone            *RefundTombstone    `json:"tombstone,omitempty"`
	PreviousSubscription *SubscriptionRecord `json:"previous_subscription,omitempty"`
	Subscription         *SubscriptionRecord `json:"subscription,omitempty"`
	StateApplied         bool                `json:"state_applied,omitempty"`
	StateReason          string              `json:"state_reason,omitempty"`
}

// ProcessorConfig configures a Processor.
type ProcessorConfig struct {
	// Store persists idempotency logs, refund tombstones, and subscription states.
	// Defaults to NewMemoryStore() when nil.
	Store EventLogStore
	// Handler is invoked for every accepted event.
	Handler EventHandler
	// Verifiers registers optional per-provider signature verification hooks.
	Verifiers map[Provider]Verifier
	// StateMachinePolicy tunes subscription state machine behavior.
	StateMachinePolicy StateMachinePolicy
	// TombstoneWindow ignores refund-before-purchase tombstones older than this
	// window when > 0. Set DisableTombstoneWindow=true to record tombstones of any age.
	TombstoneWindow        time.Duration
	DisableTombstoneWindow bool
	// RecordDisputeTombstones, when true, also records full tombstones on charge.dispute/chargeback events.
	RecordDisputeTombstones bool
	// ForwardIgnoredToHandler invokes Handler even for KindIgnored events when true.
	ForwardIgnoredToHandler bool
	// MaxBodyBytes caps HTTP webhook bodies (defaults to 4 MiB).
	MaxBodyBytes int64
	// Now optionally overrides the clock used for tombstone age checks.
	Now func() time.Time
}

// Processor orchestrates multi-provider webhook verification, normalization,
// idempotent event logging, refund tombstone protection, monotonic subscription
// state transitions, and user callback dispatch.
type Processor struct {
	cfg   ProcessorConfig
	store EventLogStore
	locks [64]sync.Mutex // striped in-process serialization per order/subscription key
}

// NewProcessor creates a Processor with sensible defaults.
func NewProcessor(cfg ProcessorConfig) *Processor {
	store := cfg.Store
	if store == nil {
		store = NewMemoryStore()
	}
	if cfg.TombstoneWindow == 0 && !cfg.DisableTombstoneWindow {
		cfg.TombstoneWindow = DefaultTombstoneWindow
	}
	if cfg.MaxBodyBytes <= 0 {
		cfg.MaxBodyBytes = DefaultMaxBodyBytes
	}
	if cfg.Now == nil {
		cfg.Now = func() time.Time { return time.Now().UTC() }
	}
	verifiers := make(map[Provider]Verifier, len(cfg.Verifiers))
	for k, v := range cfg.Verifiers {
		if v != nil {
			verifiers[k] = v
		}
	}
	cfg.Verifiers = verifiers
	return &Processor{cfg: cfg, store: store}
}

// Store returns the underlying EventLogStore.
func (p *Processor) Store() EventLogStore { return p.store }

func (p *Processor) lockEntity(key string) func() {
	if key == "" {
		return func() {}
	}
	h := fnv.New32a()
	_, _ = h.Write([]byte(key))
	idx := h.Sum32() % uint32(len(p.locks))
	p.locks[idx].Lock()
	return p.locks[idx].Unlock
}

func (p *Processor) verifierFor(provider Provider) Verifier {
	if v, ok := p.cfg.Verifiers[provider]; ok {
		return v
	}
	if provider == ProviderPaddleClassic || provider == ProviderPaddleBilling {
		if v, ok := p.cfg.Verifiers[ProviderPaddle]; ok {
			return v
		}
	}
	return nil
}

// ProcessRaw verifies (if a Verifier is registered for provider), normalizes,
// and processes a raw provider webhook payload.
func (p *Processor) ProcessRaw(ctx context.Context, provider Provider, headers http.Header, body []byte) (ProcessResult, error) {
	if verifier := p.verifierFor(provider); verifier != nil {
		if err := verifier(ctx, headers, body); err != nil {
			return ProcessResult{}, fmt.Errorf("%w: %v", ErrVerificationFailed, err)
		}
	}
	ev, err := Normalize(provider, headers, body)
	if err != nil {
		return ProcessResult{}, err
	}
	return p.ProcessEvent(ctx, ev)
}

// ProcessEvent runs idempotency, refund tombstone checks, monotonic subscription
// state transitions, and user handler dispatch on an already-normalized event.
func (p *Processor) ProcessEvent(ctx context.Context, event *NormalizedEvent) (ProcessResult, error) {
	if event == nil || strings.TrimSpace(event.EventID) == "" {
		return ProcessResult{}, ErrMissingEventID
	}

	// 1. Atomic idempotency claim.
	acq, err := p.store.Acquire(ctx, event)
	if err != nil {
		return ProcessResult{Event: event}, err
	}
	if acq.Duplicate {
		return ProcessResult{Outcome: OutcomeDuplicate, Event: event}, nil
	}
	if acq.InProgress {
		return ProcessResult{Outcome: OutcomeInProgress, Event: event}, ErrEventInProgress
	}

	// Serialize entity mutations (order / subscription) in-process for safe concurrency.
	entityKey := ""
	if event.SubscriptionID != "" {
		entityKey = string(event.Provider) + ":sub:" + event.SubscriptionID
	} else if event.OrderID != "" {
		entityKey = string(event.Provider) + ":ord:" + event.OrderID
	}
	unlock := p.lockEntity(entityKey)
	defer unlock()

	// Ensure any panic releases the event as failed so it never gets wedged in-progress.
	finalized := false
	defer func() {
		if !finalized {
			if r := recover(); r != nil {
				_ = p.store.MarkFailed(context.WithoutCancel(ctx), event.Provider, event.EventID, fmt.Errorf("handler panic: %v", r))
				panic(r)
			}
		}
	}()

	markDone := func(outcome Outcome, res ProcessResult) (ProcessResult, error) {
		if err := p.store.MarkProcessed(ctx, event.Provider, event.EventID); err != nil {
			_ = p.store.MarkFailed(ctx, event.Provider, event.EventID, err)
			finalized = true
			return ProcessResult{}, err
		}
		finalized = true
		res.Outcome = outcome
		res.Event = event
		return res, nil
	}

	markErr := func(cause error) (ProcessResult, error) {
		_ = p.store.MarkFailed(context.WithoutCancel(ctx), event.Provider, event.EventID, cause)
		finalized = true
		return ProcessResult{Event: event}, cause
	}

	// 2. Ignored provider events.
	if event.Kind == KindIgnored && !p.cfg.ForwardIgnoredToHandler {
		return markDone(OutcomeIgnored, ProcessResult{})
	}

	var info ProcessInfo

	// 3. Refund tombstones:
	//    - On refund/partial_refund (and optionally dispute): record tombstone first.
	//    - On purchase/subscription_created: block resurrection if full tombstone exists!
	switch event.Kind {
	case KindRefund, KindPartialRefund:
		if len(event.AllOrderRefs()) > 0 {
			shouldRecord := true
			if p.cfg.TombstoneWindow > 0 && !event.OccurredAt.IsZero() {
				if p.cfg.Now().UTC().Sub(event.OccurredAt.UTC()) > p.cfg.TombstoneWindow {
					shouldRecord = false
				}
			}
			if shouldRecord {
				reason := ""
				if event.Metadata != nil {
					reason, _ = event.Metadata["refund_reason"].(string)
				}
				tomb, err := p.store.RecordRefundTombstone(ctx, RefundTombstone{
					Provider:      event.Provider,
					OrderID:       event.OrderID,
					Refs:          event.AllOrderRefs(),
					EventID:       event.EventID,
					Full:          event.Kind == KindRefund,
					RefundedCents: event.RefundedCents,
					TotalCents:    event.AmountCents,
					Currency:      event.Currency,
					Reason:        reason,
					OccurredAt:    event.OccurredAt,
					RecordedAt:    p.cfg.Now().UTC(),
				})
				if err != nil {
					return markErr(err)
				}
				info.Tombstone = tomb
			}
		}

	case KindDispute:
		if p.cfg.RecordDisputeTombstones && len(event.AllOrderRefs()) > 0 {
			tomb, err := p.store.RecordRefundTombstone(ctx, RefundTombstone{
				Provider:      event.Provider,
				OrderID:       event.OrderID,
				Refs:          event.AllOrderRefs(),
				EventID:       event.EventID,
				Full:          true,
				RefundedCents: event.AmountCents,
				TotalCents:    event.AmountCents,
				Currency:      event.Currency,
				Reason:        "dispute",
				OccurredAt:    event.OccurredAt,
				RecordedAt:    p.cfg.Now().UTC(),
			})
			if err != nil {
				return markErr(err)
			}
			info.Tombstone = tomb
		}

	case KindPurchase, KindSubscriptionCreated:
		refs := event.AllOrderRefs()
		if len(refs) > 0 {
			refunded, tomb, err := p.store.IsRefunded(ctx, event.Provider, event.OrderID, refs...)
			if err != nil {
				return markErr(err)
			}
			if refunded {
				return markDone(OutcomeTombstoned, ProcessResult{Tombstone: tomb})
			}
			info.Tombstone = tomb
		}
	}

	// 4. Monotonic subscription state machine guard.
	var pendingSubRecord *SubscriptionRecord
	if tr := TransitionFromEvent(event); tr != nil {
		cur, err := p.store.GetSubscriptionState(ctx, event.Provider, event.SubscriptionID)
		if err != nil {
			return markErr(err)
		}
		next, applied, reason := ApplySubscriptionTransition(cur, *tr, p.cfg.StateMachinePolicy)
		next.Provider = event.Provider
		next.SubscriptionID = event.SubscriptionID

		info.PreviousSubscription = cur
		info.Subscription = &next
		info.StateApplied = applied
		info.StateReason = reason

		if !applied {
			return markDone(OutcomeStale, ProcessResult{
				Tombstone:            info.Tombstone,
				PreviousSubscription: cur,
				Subscription:         &next,
				StateApplied:         false,
				StateReason:          reason,
			})
		}
		pendingSubRecord = &next
	}

	// 5. Invoke user handler BEFORE persisting state transition & marking processed
	// so transient handler failures leave state clean and allow clean provider retry!
	if p.cfg.Handler != nil {
		if err := p.cfg.Handler(ctx, event, info); err != nil {
			return markErr(err)
		}
	}

	if pendingSubRecord != nil {
		if err := p.store.SaveSubscriptionState(ctx, event.Provider, event.SubscriptionID, *pendingSubRecord); err != nil {
			return markErr(err)
		}
	}

	return markDone(OutcomeProcessed, ProcessResult{
		Tombstone:            info.Tombstone,
		PreviousSubscription: info.PreviousSubscription,
		Subscription:         info.Subscription,
		StateApplied:         info.StateApplied,
		StateReason:          info.StateReason,
	})
}

// HTTPHandler returns a stdlib http.Handler for receiving webhooks from provider.
func (p *Processor) HTTPHandler(provider Provider) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			writeWebhookJSON(w, http.StatusMethodNotAllowed, map[string]any{"received": false, "error": "Method not allowed"})
			return
		}
		status, payload := p.handleHTTPRequest(r.Context(), provider, r)
		writeWebhookJSON(w, status, payload)
	})
}

// WebHandler returns a Laravel for Go web.Handler for receiving webhooks from provider.
func (p *Processor) WebHandler(provider Provider) web.Handler {
	return func(r *web.Request) *web.Response {
		status, payload := p.handleHTTPRequest(r.Context(), provider, r.Request)
		return web.JSON(payload).
			WithStatus(status).
			WithHeader("Cache-Control", "no-store")
	}
}

func (p *Processor) handleHTTPRequest(ctx context.Context, provider Provider, r *http.Request) (int, map[string]any) {
	body, err := io.ReadAll(io.LimitReader(r.Body, p.cfg.MaxBodyBytes+1))
	if err != nil {
		return http.StatusBadRequest, map[string]any{"received": false, "error": "Failed to read request body"}
	}
	if int64(len(body)) > p.cfg.MaxBodyBytes {
		return http.StatusRequestEntityTooLarge, map[string]any{"received": false, "error": "Webhook payload too large"}
	}

	res, err := p.ProcessRaw(ctx, provider, r.Header, body)
	if err != nil {
		switch {
		case errors.Is(err, ErrVerificationFailed):
			return http.StatusUnauthorized, map[string]any{"received": false, "error": "Invalid webhook signature"}
		case errors.Is(err, ErrUnsupportedProvider):
			return http.StatusNotFound, map[string]any{"received": false, "error": "Unsupported payment provider"}
		case errors.Is(err, ErrInvalidPayload), errors.Is(err, ErrMissingEventID):
			return http.StatusBadRequest, map[string]any{"received": false, "error": err.Error()}
		case errors.Is(err, ErrEventCollision):
			return http.StatusConflict, map[string]any{"received": false, "error": err.Error()}
		case errors.Is(err, ErrEventInProgress):
			return http.StatusServiceUnavailable, map[string]any{"received": false, "error": err.Error()}
		default:
			return http.StatusInternalServerError, map[string]any{"received": false, "error": "Webhook processing failed"}
		}
	}

	out := map[string]any{
		"received": true,
		"outcome":  string(res.Outcome),
	}
	if res.Event != nil {
		out["event_id"] = res.Event.EventID
		out["kind"] = string(res.Event.Kind)
	}
	return http.StatusOK, out
}

func writeWebhookJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}
