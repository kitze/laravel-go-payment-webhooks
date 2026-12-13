package paymentwebhooks

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"go.laravel.com/web"
)

const (
	// DefaultTombstoneWindow caps how old a refund-before-purchase event may be
	// when recording a tombstone (0 disables the age check).
	DefaultTombstoneWindow = 7 * 24 * time.Hour
	// DefaultMaxBodyBytes limits HTTP webhook request bodies to 4 MiB.
	DefaultMaxBodyBytes int64 = 4 << 20
	// defaultFinalizeTimeout bounds detached cleanup/finalization operations
	// when the incoming HTTP request context has already been canceled.
	defaultFinalizeTimeout = 5 * time.Second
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

// TxEventHandler is the user callback invoked inside the same PostgreSQL transaction
// as webhook event acquisition, tombstone updates, subscription state transition,
// and event finalization via Processor.ProcessEventTransactional.
type TxEventHandler func(ctx context.Context, tx pgx.Tx, event *NormalizedEvent, info ProcessInfo) error

// ProcessInfo delivers state-machine and tombstone context to EventHandler.
type ProcessInfo struct {
	Tombstone            *RefundTombstone
	PreviousSubscription *SubscriptionRecord
	Subscription         *SubscriptionRecord
	StateApplied         bool
	StateReason          string
}

func cloneProcessInfo(in ProcessInfo) ProcessInfo {
	out := in
	if in.Tombstone != nil {
		cp := cloneTombstone(in.Tombstone)
		out.Tombstone = &cp
	}
	out.PreviousSubscription = cloneSubscriptionRecord(in.PreviousSubscription)
	out.Subscription = cloneSubscriptionRecord(in.Subscription)
	return out
}

// ProcessResult is returned by Processor.ProcessRaw, Processor.ProcessEvent,
// and Processor.ProcessEventTransactional.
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

type entityLockEntry struct {
	sem  chan struct{}
	refs int
}

type heldEntityLocksKey struct{}

// Processor orchestrates multi-provider webhook verification, normalization,
// idempotent event logging, refund tombstone protection, monotonic subscription
// state transitions, and user callback dispatch.
type Processor struct {
	cfg         ProcessorConfig
	store       EventLogStore
	entityMu    sync.Mutex
	entityLocks map[string]*entityLockEntry
}

// NewProcessor creates a Processor with sensible defaults.
func NewProcessor(cfg ProcessorConfig) *Processor {
	store := cfg.Store
	if store == nil {
		store = NewMemoryStore()
	}
	if cfg.DisableTombstoneWindow {
		cfg.TombstoneWindow = 0
	} else if cfg.TombstoneWindow == 0 {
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
	return &Processor{
		cfg:         cfg,
		store:       store,
		entityLocks: make(map[string]*entityLockEntry),
	}
}

// Store returns the underlying EventLogStore.
func (p *Processor) Store() EventLogStore { return p.store }

func (p *Processor) acquireEntityLock(ctx context.Context, key string) (context.Context, func(), error) {
	if key == "" {
		return ctx, func() {}, nil
	}
	if held, _ := ctx.Value(heldEntityLocksKey{}).(map[string]struct{}); held != nil {
		if _, alreadyHeld := held[key]; alreadyHeld {
			return ctx, nil, ErrReentrantEntityLock
		}
	}

	p.entityMu.Lock()
	if p.entityLocks == nil {
		p.entityLocks = make(map[string]*entityLockEntry)
	}
	entry, ok := p.entityLocks[key]
	if !ok {
		entry = &entityLockEntry{sem: make(chan struct{}, 1)}
		p.entityLocks[key] = entry
	}
	entry.refs++
	p.entityMu.Unlock()

	releaseRef := func() {
		p.entityMu.Lock()
		entry.refs--
		if entry.refs == 0 && p.entityLocks[key] == entry {
			delete(p.entityLocks, key)
		}
		p.entityMu.Unlock()
	}

	select {
	case entry.sem <- struct{}{}:
	case <-ctx.Done():
		releaseRef()
		return ctx, nil, ctx.Err()
	}

	nextHeld := make(map[string]struct{})
	if held, _ := ctx.Value(heldEntityLocksKey{}).(map[string]struct{}); held != nil {
		for k := range held {
			nextHeld[k] = struct{}{}
		}
	}
	nextHeld[key] = struct{}{}
	nextCtx := context.WithValue(ctx, heldEntityLocksKey{}, nextHeld)

	var once sync.Once
	unlock := func() {
		once.Do(func() {
			<-entry.sem
			releaseRef()
		})
	}
	return nextCtx, unlock, nil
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

func detachedFinalizeCtx(ctx context.Context) (context.Context, context.CancelFunc) {
	base := ctx
	if base == nil {
		base = context.Background()
	}
	return context.WithTimeout(context.WithoutCancel(base), defaultFinalizeTimeout)
}

func paymentSpecificRefsForKind(ev *NormalizedEvent) []string {
	refs := ev.AllOrderRefs()
	if ev.Kind != KindRenewal || strings.TrimSpace(ev.SubscriptionID) == "" {
		return refs
	}
	subID := strings.TrimSpace(ev.SubscriptionID)
	out := make([]string, 0, len(refs))
	for _, r := range refs {
		if r != subID {
			out = append(out, r)
		}
	}
	return out
}

func (p *Processor) buildRefundTombstone(ev *NormalizedEvent) (RefundTombstone, bool) {
	refs := ev.AllOrderRefs()
	if len(refs) == 0 {
		return RefundTombstone{}, false
	}
	if ev.Kind == KindDispute {
		if !p.cfg.RecordDisputeTombstones {
			return RefundTombstone{}, false
		}
		return RefundTombstone{
			Provider:      ev.Provider,
			OrderID:       ev.OrderID,
			Refs:          refs,
			EventID:       ev.EventID,
			Full:          true,
			RefundedCents: ev.AmountCents,
			TotalCents:    ev.AmountCents,
			Currency:      ev.Currency,
			Reason:        "dispute",
			OccurredAt:    ev.OccurredAt,
			RecordedAt:    p.cfg.Now().UTC(),
		}, true
	}

	if p.cfg.TombstoneWindow > 0 && !ev.OccurredAt.IsZero() {
		if p.cfg.Now().UTC().Sub(ev.OccurredAt.UTC()) > p.cfg.TombstoneWindow {
			return RefundTombstone{}, false
		}
	}
	reason := ""
	if ev.Metadata != nil {
		reason, _ = ev.Metadata["refund_reason"].(string)
	}
	return RefundTombstone{
		Provider:      ev.Provider,
		OrderID:       ev.OrderID,
		Refs:          refs,
		EventID:       ev.EventID,
		RefundID:      ev.RefundID,
		Full:          ev.Kind == KindRefund,
		Cumulative:    ev.RefundAmountCumulative,
		RefundedCents: ev.RefundedCents,
		TotalCents:    ev.AmountCents,
		Currency:      ev.Currency,
		Reason:        reason,
		OccurredAt:    ev.OccurredAt,
		RecordedAt:    p.cfg.Now().UTC(),
	}, true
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
	if ctx == nil {
		ctx = context.Background()
	}

	// Capture an immutable snapshot of event identity and fields immediately so
	// callback mutations can never corrupt event finalization or state persistence.
	snap := cloneNormalizedEvent(event)
	claimProvider := snap.Provider
	claimEventID := strings.TrimSpace(snap.EventID)
	claimSubID := strings.TrimSpace(snap.SubscriptionID)
	claimSettlementKey := strings.TrimSpace(snap.SettlementKey)
	claimKind := snap.Kind

	// 1. Atomic idempotency claim.
	acq, err := p.store.Acquire(ctx, snap)
	if err != nil {
		return ProcessResult{Event: cloneNormalizedEvent(snap)}, err
	}
	if acq.Duplicate {
		return ProcessResult{Outcome: OutcomeDuplicate, Event: cloneNormalizedEvent(snap)}, nil
	}
	if acq.InProgress {
		return ProcessResult{Outcome: OutcomeInProgress, Event: cloneNormalizedEvent(snap)}, ErrEventInProgress
	}
	claimLeaseToken := acq.LeaseToken

	markProcessedStore := func(fctx context.Context) error {
		if ls, ok := p.store.(LeaseEventLogStore); ok && claimLeaseToken != "" {
			return ls.MarkProcessedWithLease(fctx, claimProvider, claimEventID, claimLeaseToken)
		}
		return p.store.MarkProcessed(fctx, claimProvider, claimEventID)
	}

	markFailedStore := func(fctx context.Context, cause error) error {
		if ls, ok := p.store.(LeaseEventLogStore); ok && claimLeaseToken != "" {
			return ls.MarkFailedWithLease(fctx, claimProvider, claimEventID, claimLeaseToken, cause)
		}
		return p.store.MarkFailed(fctx, claimProvider, claimEventID, cause)
	}

	// Ensure any panic releases the event as failed using a bounded detached context
	// so it never gets wedged in-progress.
	finalized := false
	defer func() {
		if !finalized {
			if r := recover(); r != nil {
				fctx, cancel := detachedFinalizeCtx(ctx)
				_ = markFailedStore(fctx, fmt.Errorf("handler panic: %v", r))
				cancel()
				panic(r)
			}
		}
	}()

	markDone := func(outcome Outcome, res ProcessResult) (ProcessResult, error) {
		fctx, cancel := detachedFinalizeCtx(ctx)
		procErr := markProcessedStore(fctx)
		cancel()
		if procErr != nil {
			failCtx, failCancel := detachedFinalizeCtx(ctx)
			failErr := markFailedStore(failCtx, procErr)
			failCancel()
			if failErr == nil {
				finalized = true
				return ProcessResult{}, procErr
			}
			return ProcessResult{}, errors.Join(procErr, failErr)
		}
		finalized = true
		res.Outcome = outcome
		res.Event = cloneNormalizedEvent(snap)
		return res, nil
	}

	markErr := func(cause error) (ProcessResult, error) {
		fctx, cancel := detachedFinalizeCtx(ctx)
		failErr := markFailedStore(fctx, cause)
		cancel()
		if failErr == nil {
			finalized = true
			return ProcessResult{Event: cloneNormalizedEvent(snap)}, cause
		}
		return ProcessResult{Event: cloneNormalizedEvent(snap)}, errors.Join(cause, failErr)
	}

	// 2. Ignored provider events.
	if claimKind == KindIgnored && !p.cfg.ForwardIgnoredToHandler {
		return markDone(OutcomeIgnored, ProcessResult{})
	}

	// 2b. Checkout settlement deduplication (e.g. Stripe checkout.session.completed vs async_payment_succeeded).
	if claimSettlementKey != "" {
		if ss, ok := p.store.(SettlementDedupStore); ok {
			settled, err := ss.IsSettled(ctx, claimProvider, claimSettlementKey)
			if err != nil {
				return markErr(err)
			}
			if settled {
				return markDone(OutcomeDuplicate, ProcessResult{})
			}
		}
	}

	var info ProcessInfo

	// 3. Refund tombstones:
	//    - On refund/partial_refund (and optionally dispute): record tombstone first.
	//    - On purchase/subscription_created/renewal: block resurrection if full tombstone exists.
	switch claimKind {
	case KindRefund, KindPartialRefund, KindDispute:
		if tombReq, ok := p.buildRefundTombstone(snap); ok {
			tomb, err := p.store.RecordRefundTombstone(ctx, tombReq)
			if err != nil {
				return markErr(err)
			}
			info.Tombstone = tomb
		}

	case KindPurchase, KindSubscriptionCreated, KindRenewal:
		refs := paymentSpecificRefsForKind(snap)
		if len(refs) > 0 {
			refunded, tomb, err := p.store.IsRefunded(ctx, claimProvider, "", refs...)
			if err != nil {
				return markErr(err)
			}
			if refunded {
				return markDone(OutcomeTombstoned, ProcessResult{Tombstone: tomb})
			}
			info.Tombstone = tomb
		}
	}

	// 4. Monotonic subscription state machine guard (preview before callback).
	var pendingTransition *SubscriptionTransition
	if tr := TransitionFromEvent(snap); tr != nil {
		cur, err := p.store.GetSubscriptionState(ctx, claimProvider, claimSubID)
		if err != nil {
			return markErr(err)
		}
		next, applied, reason := ApplySubscriptionTransition(cur, *tr, p.cfg.StateMachinePolicy)
		next.Provider = claimProvider
		next.SubscriptionID = claimSubID

		info.PreviousSubscription = cloneSubscriptionRecord(cur)
		info.Subscription = cloneSubscriptionRecord(&next)
		info.StateApplied = applied
		info.StateReason = reason

		if !applied {
			// Stale/restricted subscription transitions on pure lifecycle events short-circuit to OutcomeStale.
			// Financially distinct renewal invoices still invoke the handler with StateApplied=false
			// while preserving the newer/restricted subscription state!
			if claimKind != KindRenewal {
				return markDone(OutcomeStale, ProcessResult{
					Tombstone:            info.Tombstone,
					PreviousSubscription: cloneSubscriptionRecord(cur),
					Subscription:         cloneSubscriptionRecord(&next),
					StateApplied:         false,
					StateReason:          reason,
				})
			}
		} else {
			pendingTransition = tr
		}
	}

	// 5. Invoke user handler OUTSIDE any entity lock with independent deep-copied
	// arguments so reentrant processing never deadlocks and mutations cannot corrupt state.
	if p.cfg.Handler != nil {
		handlerEvent := cloneNormalizedEvent(snap)
		handlerInfo := cloneProcessInfo(info)
		if err := p.cfg.Handler(ctx, handlerEvent, handlerInfo); err != nil {
			return markErr(err)
		}
	}

	// 6. Atomically re-evaluate and persist subscription state transition.
	if pendingTransition != nil {
		fctx, cancel := detachedFinalizeCtx(ctx)
		if atomicStore, ok := p.store.(AtomicSubscriptionStore); ok {
			prev, next, applied, reason, err := atomicStore.TransitionSubscriptionState(fctx, claimProvider, claimSubID, *pendingTransition, p.cfg.StateMachinePolicy)
			cancel()
			if err != nil {
				return markErr(err)
			}
			info.PreviousSubscription = prev
			info.Subscription = cloneSubscriptionRecord(&next)
			info.StateApplied = applied
			info.StateReason = reason
		} else {
			entityKey := string(claimProvider) + ":sub:" + claimSubID
			_, unlock, lockErr := p.acquireEntityLock(fctx, entityKey)
			if lockErr != nil {
				cancel()
				return markErr(lockErr)
			}
			cur, getErr := p.store.GetSubscriptionState(fctx, claimProvider, claimSubID)
			if getErr != nil {
				unlock()
				cancel()
				return markErr(getErr)
			}
			next, applied, reason := ApplySubscriptionTransition(cur, *pendingTransition, p.cfg.StateMachinePolicy)
			next.Provider = claimProvider
			next.SubscriptionID = claimSubID
			if applied {
				if saveErr := p.store.SaveSubscriptionState(fctx, claimProvider, claimSubID, next); saveErr != nil {
					unlock()
					cancel()
					return markErr(saveErr)
				}
			}
			unlock()
			cancel()
			info.PreviousSubscription = cloneSubscriptionRecord(cur)
			info.Subscription = cloneSubscriptionRecord(&next)
			info.StateApplied = applied
			info.StateReason = reason
		}
	}

	if claimSettlementKey != "" {
		if ss, ok := p.store.(SettlementDedupStore); ok {
			fctx, cancel := detachedFinalizeCtx(ctx)
			settleErr := ss.MarkSettled(fctx, claimProvider, claimSettlementKey, claimEventID)
			cancel()
			if settleErr != nil {
				return markErr(settleErr)
			}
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

// ProcessEventTransactional executes event acquisition, tombstone updates, monotonic
// subscription state transitions, user business database writes (via handler), and
// event completion atomically within a single PostgreSQL transaction.
//
// If handler, persistence, or commit fails, the entire transaction rolls back so
// retries produce at most one committed business effect. Requires PostgresStore.
func (p *Processor) ProcessEventTransactional(ctx context.Context, event *NormalizedEvent, handler TxEventHandler) (ProcessResult, error) {
	if event == nil || strings.TrimSpace(event.EventID) == "" {
		return ProcessResult{}, ErrMissingEventID
	}
	pgStore, ok := p.store.(*PostgresStore)
	if !ok {
		return ProcessResult{}, errors.New("paymentwebhooks: ProcessEventTransactional requires PostgresStore")
	}
	if ctx == nil {
		ctx = context.Background()
	}

	snap := cloneNormalizedEvent(event)
	claimProvider := snap.Provider
	claimEventID := strings.TrimSpace(snap.EventID)
	claimSubID := strings.TrimSpace(snap.SubscriptionID)
	claimSettlementKey := strings.TrimSpace(snap.SettlementKey)
	claimKind := snap.Kind

	// Acquire advisory locks in a canonical deterministic order: event, order refs (sorted), subscription.
	locks := []LockScope{{
		Namespace: "event",
		Key:       string(claimProvider) + ":" + claimEventID,
	}}
	if claimKind == KindRefund || claimKind == KindPartialRefund || (claimKind == KindDispute && p.cfg.RecordDisputeTombstones) {
		refs := snap.AllOrderRefs()
		sort.Strings(refs)
		for _, ref := range refs {
			locks = append(locks, LockScope{
				Namespace: "order",
				Key:       string(claimProvider) + ":" + ref,
			})
		}
	}
	if claimSubID != "" {
		locks = append(locks, LockScope{
			Namespace: "subscription",
			Key:       string(claimProvider) + ":" + claimSubID,
		})
	}

	var result ProcessResult
	err := pgStore.WithScopedTx(ctx, locks, func(tx pgx.Tx) error {
		acq, err := pgStore.acquireTx(ctx, tx, snap)
		if err != nil {
			return err
		}
		if acq.Duplicate {
			result = ProcessResult{Outcome: OutcomeDuplicate, Event: cloneNormalizedEvent(snap)}
			return nil
		}
		if acq.InProgress {
			result = ProcessResult{Outcome: OutcomeInProgress, Event: cloneNormalizedEvent(snap)}
			return ErrEventInProgress
		}

		if claimKind == KindIgnored && !p.cfg.ForwardIgnoredToHandler {
			if err := pgStore.markProcessedTx(ctx, tx, claimProvider, claimEventID, acq.LeaseToken, ""); err != nil {
				return err
			}
			result = ProcessResult{Outcome: OutcomeIgnored, Event: cloneNormalizedEvent(snap)}
			return nil
		}

		if claimSettlementKey != "" {
			sql := fmt.Sprintf(`SELECT 1 FROM %s WHERE provider = $1 AND settlement_key = $2 AND status = $3 LIMIT 1`, pgStore.eventsTable)
			var one int
			qErr := tx.QueryRow(ctx, sql, string(claimProvider), claimSettlementKey, string(EventStatusProcessed)).Scan(&one)
			if qErr == nil {
				if err := pgStore.markProcessedTx(ctx, tx, claimProvider, claimEventID, acq.LeaseToken, ""); err != nil {
					return err
				}
				result = ProcessResult{Outcome: OutcomeDuplicate, Event: cloneNormalizedEvent(snap)}
				return nil
			}
			if !errors.Is(qErr, pgx.ErrNoRows) {
				return qErr
			}
		}

		var info ProcessInfo
		switch claimKind {
		case KindRefund, KindPartialRefund, KindDispute:
			if tombReq, ok := p.buildRefundTombstone(snap); ok {
				tomb, err := pgStore.recordRefundTombstoneTx(ctx, tx, tombReq)
				if err != nil {
					return err
				}
				info.Tombstone = tomb
			}
		case KindPurchase, KindSubscriptionCreated, KindRenewal:
			refs := paymentSpecificRefsForKind(snap)
			if len(refs) > 0 {
				refunded, tomb, err := pgStore.isRefundedQuery(ctx, tx.QueryRow, claimProvider, "", refs...)
				if err != nil {
					return err
				}
				if refunded {
					if err := pgStore.markProcessedTx(ctx, tx, claimProvider, claimEventID, acq.LeaseToken, ""); err != nil {
						return err
					}
					result = ProcessResult{Outcome: OutcomeTombstoned, Event: cloneNormalizedEvent(snap), Tombstone: tomb}
					return nil
				}
				info.Tombstone = tomb
			}
		}

		if tr := TransitionFromEvent(snap); tr != nil {
			prev, next, applied, reason, err := pgStore.transitionSubscriptionStateTx(ctx, tx, claimProvider, claimSubID, *tr, p.cfg.StateMachinePolicy)
			if err != nil {
				return err
			}
			info.PreviousSubscription = prev
			info.Subscription = cloneSubscriptionRecord(&next)
			info.StateApplied = applied
			info.StateReason = reason
			if !applied && claimKind != KindRenewal {
				if err := pgStore.markProcessedTx(ctx, tx, claimProvider, claimEventID, acq.LeaseToken, ""); err != nil {
					return err
				}
				result = ProcessResult{
					Outcome:              OutcomeStale,
					Event:                cloneNormalizedEvent(snap),
					Tombstone:            info.Tombstone,
					PreviousSubscription: info.PreviousSubscription,
					Subscription:         info.Subscription,
					StateApplied:         false,
					StateReason:          reason,
				}
				return nil
			}
		}

		if handler != nil {
			if err := handler(ctx, tx, cloneNormalizedEvent(snap), cloneProcessInfo(info)); err != nil {
				return err
			}
		}

		if err := pgStore.markProcessedTx(ctx, tx, claimProvider, claimEventID, acq.LeaseToken, claimSettlementKey); err != nil {
			return err
		}

		result = ProcessResult{
			Outcome:              OutcomeProcessed,
			Event:                cloneNormalizedEvent(snap),
			Tombstone:            info.Tombstone,
			PreviousSubscription: info.PreviousSubscription,
			Subscription:         info.Subscription,
			StateApplied:         info.StateApplied,
			StateReason:          info.StateReason,
		}
		return nil
	})
	if err != nil {
		return ProcessResult{Event: cloneNormalizedEvent(snap)}, err
	}
	return result, nil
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
