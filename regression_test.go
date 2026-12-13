package paymentwebhooks_test

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	laravel "go.laravel.com"
	"go.laravel.com/config"

	pw "github.com/kitze/laravel-go-payment-webhooks"
)

func TestProcessingLeaseExpiryAndOwnershipProtection(t *testing.T) {
	t.Parallel()

	start := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name     string
		newStore func(nowFn func() time.Time) pw.LeaseEventLogStore
	}{
		{
			name: "MemoryStore",
			newStore: func(nowFn func() time.Time) pw.LeaseEventLogStore {
				return pw.NewMemoryStore(
					pw.WithMemoryClock(nowFn),
					pw.WithMemoryProcessingLease(5*time.Minute),
				)
			},
		},
		{
			name: "PostgresStore",
			newStore: func(nowFn func() time.Time) pw.LeaseEventLogStore {
				return pw.NewPostgresStore(
					newFakePGXDB(),
					pw.WithPostgresClock(nowFn),
					pw.WithProcessingLease(5*time.Minute),
				)
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var mu sync.Mutex
			now := start
			store := tc.newStore(func() time.Time {
				mu.Lock()
				defer mu.Unlock()
				return now
			})
			ctx := context.Background()
			ev := &pw.NormalizedEvent{
				Provider:   pw.ProviderStripe,
				EventID:    "evt_lease_1",
				EventType:  "checkout.session.completed",
				Kind:       pw.KindPurchase,
				OrderID:    "cs_lease_1",
				RawPayload: []byte(`{"id":"evt_lease_1"}`),
				OccurredAt: start,
			}

			// Worker 1 acquires lease and crashes (never finalizes).
			acq1, err := store.Acquire(ctx, ev)
			if err != nil || !acq1.Acquired || acq1.LeaseToken == "" {
				t.Fatalf("acq1 = (%+v, %v), want acquired with lease token", acq1, err)
			}

			// Before expiry, Worker 2 sees InProgress.
			acqMid, err := store.Acquire(ctx, ev)
			if err != nil || !acqMid.InProgress {
				t.Fatalf("acqMid = (%+v, %v), want InProgress", acqMid, err)
			}

			// Advance clock beyond 5m lease; Worker 2 atomically reclaims with new token.
			mu.Lock()
			now = now.Add(6 * time.Minute)
			mu.Unlock()

			acq2, err := store.Acquire(ctx, ev)
			if err != nil || !acq2.Acquired || acq2.LeaseToken == "" || acq2.LeaseToken == acq1.LeaseToken {
				t.Fatalf("acq2 = (%+v, %v), want reclaimed with distinct token", acq2, err)
			}

			// Stale Worker 1 cannot finalize or fail Worker 2's active claim!
			if err := store.MarkProcessedWithLease(ctx, ev.Provider, ev.EventID, acq1.LeaseToken); !errors.Is(err, pw.ErrLeaseLost) {
				t.Fatalf("stale MarkProcessedWithLease err = %v, want ErrLeaseLost", err)
			}
			if err := store.MarkFailedWithLease(ctx, ev.Provider, ev.EventID, acq1.LeaseToken, errors.New("stale")); !errors.Is(err, pw.ErrLeaseLost) {
				t.Fatalf("stale MarkFailedWithLease err = %v, want ErrLeaseLost", err)
			}

			// Worker 2 finalizes cleanly with its current lease token.
			if err := store.MarkProcessedWithLease(ctx, ev.Provider, ev.EventID, acq2.LeaseToken); err != nil {
				t.Fatalf("Worker 2 MarkProcessedWithLease: %v", err)
			}

			// Subsequent delivery is Duplicate.
			acq3, err := store.Acquire(ctx, ev)
			if err != nil || !acq3.Duplicate {
				t.Fatalf("acq3 = (%+v, %v), want Duplicate", acq3, err)
			}
		})
	}
}

func TestAtomicCrossInstanceSubscriptionTransitionInterleaving(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	now := time.Date(2026, 12, 10, 10, 0, 0, 0, time.UTC)
	sharedDB := newFakePGXDB()
	storeA := pw.NewPostgresStore(sharedDB, pw.WithPostgresClock(func() time.Time { return now }))
	storeB := pw.NewPostgresStore(sharedDB, pw.WithPostgresClock(func() time.Time { return now }))

	aEntered := make(chan struct{})
	aRelease := make(chan struct{})
	var releaseOnce sync.Once
	unlockA := func() { releaseOnce.Do(func() { close(aRelease) }) }
	t.Cleanup(unlockA)

	procA := pw.NewProcessor(pw.ProcessorConfig{
		Store: storeA,
		Handler: func(context.Context, *pw.NormalizedEvent, pw.ProcessInfo) error {
			close(aEntered)
			<-aRelease
			return nil
		},
	})
	procB := pw.NewProcessor(pw.ProcessorConfig{Store: storeB})

	// Processor A receives older active event (t0) and pauses inside its handler.
	errA := make(chan error, 1)
	go func() {
		_, err := procA.ProcessEvent(ctx, &pw.NormalizedEvent{
			Provider:       pw.ProviderStripe,
			EventID:        "evt_sub_old_active",
			EventType:      "customer.subscription.updated",
			Kind:           pw.KindSubscriptionUpdated,
			SubscriptionID: "sub_race_1",
			Status:         "active",
			OccurredAt:     now,
		})
		errA <- err
	}()
	select {
	case <-aEntered:
	case err := <-errA:
		t.Fatalf("procA exited early: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for procA")
	}

	// While procA is in handler, procB processes a newer terminal expiration (t0 + 1m).
	resB, err := procB.ProcessEvent(ctx, &pw.NormalizedEvent{
		Provider:       pw.ProviderStripe,
		EventID:        "evt_sub_new_expired",
		EventType:      "customer.subscription.deleted",
		Kind:           pw.KindSubscriptionExpired,
		SubscriptionID: "sub_race_1",
		Status:         "expired",
		OccurredAt:     now.Add(time.Minute),
	})
	if err != nil || resB.Outcome != pw.OutcomeProcessed {
		t.Fatalf("procB expired = (%+v, %v)", resB, err)
	}

	// Unblock procA; its atomic transition MUST NOT overwrite StateExpired!
	unlockA()
	if err := <-errA; err != nil {
		t.Fatalf("procA err = %v", err)
	}

	finalSub, err := storeB.GetSubscriptionState(ctx, pw.ProviderStripe, "sub_race_1")
	if err != nil || finalSub == nil || finalSub.State != pw.StateExpired {
		t.Fatalf("final subscription state = (%+v, %v), want expired", finalSub, err)
	}
}

func TestProcessEventTransactionalRollsBackOnPersistenceFailure(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	fakeDB := newFakePGXDB()
	store := pw.NewPostgresStore(fakeDB, pw.WithPostgresClock(func() time.Time { return now }))
	proc := pw.NewProcessor(pw.ProcessorConfig{Store: store, Now: func() time.Time { return now }})

	// Simulate transactional business writes committed only if tx commits.
	var committedBizEffects int
	var callbackInvocations int
	ev := &pw.NormalizedEvent{
		Provider:       pw.ProviderStripe,
		EventID:        "evt_tx_1",
		EventType:      "customer.subscription.created",
		Kind:           pw.KindSubscriptionCreated,
		SubscriptionID: "sub_tx_1",
		Status:         "active",
		OccurredAt:     now,
		RawPayload:     []byte(`{"id":"evt_tx_1"}`),
	}

	// Inject commit failure on 1st attempt: callback runs, but tx rolls back.
	fakeDB.commitErr = errors.New("simulated commit failure")
	_, err := proc.ProcessEventTransactional(ctx, ev, func(ctx context.Context, tx pgx.Tx, _ *pw.NormalizedEvent, _ pw.ProcessInfo) error {
		callbackInvocations++
		// Simulate business write bound to tx via Exec (only persists if commit succeeds).
		if _, err := tx.Exec(ctx, "UPDATE app_business_state SET applied = true"); err != nil {
			return err
		}
		// Track committed side effect only when fakeDB commits (verified below via subs/events rollback).
		return nil
	})
	if err == nil {
		t.Fatal("expected first transactional attempt to fail on commit")
	}
	if sub, _ := store.GetSubscriptionState(ctx, pw.ProviderStripe, "sub_tx_1"); sub != nil {
		t.Fatalf("subscription state should have rolled back, got %+v", sub)
	}

	// Retry succeeds and commits exactly once!
	res2, err := proc.ProcessEventTransactional(ctx, ev, func(ctx context.Context, tx pgx.Tx, _ *pw.NormalizedEvent, _ pw.ProcessInfo) error {
		callbackInvocations++
		committedBizEffects++
		return nil
	})
	if err != nil || res2.Outcome != pw.OutcomeProcessed {
		t.Fatalf("retry transactional = (%+v, %v)", res2, err)
	}

	// Duplicate delivery does NOT run callback again.
	res3, err := proc.ProcessEventTransactional(ctx, ev, func(ctx context.Context, tx pgx.Tx, _ *pw.NormalizedEvent, _ pw.ProcessInfo) error {
		callbackInvocations++
		committedBizEffects++
		return nil
	})
	if err != nil || res3.Outcome != pw.OutcomeDuplicate || committedBizEffects != 1 || callbackInvocations != 2 {
		t.Fatalf("duplicate transactional = (%+v, %v, committed=%d, calls=%d)", res3, err, committedBizEffects, callbackInvocations)
	}
}

func TestCanceledRequestContextStillFinalizesEventCleanly(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	store := pw.NewMemoryStore(pw.WithMemoryClock(func() time.Time { return now }))

	// Case 1: Context canceled inside handler AND handler returns ctx.Err() -> event reaches EventStatusFailed (retryable).
	reqCtx, cancel := context.WithCancel(context.Background())
	procFail := pw.NewProcessor(pw.ProcessorConfig{
		Store: store,
		Handler: func(ctx context.Context, _ *pw.NormalizedEvent, _ pw.ProcessInfo) error {
			cancel()
			return ctx.Err()
		},
	})
	ev1 := &pw.NormalizedEvent{
		Provider:   pw.ProviderPolar,
		EventID:    "evt_cancel_fail",
		EventType:  "order.paid",
		Kind:       pw.KindPurchase,
		OrderID:    "ord_cancel_1",
		OccurredAt: now,
	}
	if _, err := procFail.ProcessEvent(reqCtx, ev1); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	log1, ok := store.GetEventLog(pw.ProviderPolar, "evt_cancel_fail")
	if !ok || log1.Status != pw.EventStatusFailed {
		t.Fatalf("event after canceled handler failure = (%+v, %v), want status=failed (recoverable)", log1, ok)
	}

	// Case 2: Context canceled inside handler BUT handler succeeds -> detached MarkProcessed completes cleanly.
	reqCtx2, cancel2 := context.WithCancel(context.Background())
	procOK := pw.NewProcessor(pw.ProcessorConfig{
		Store: store,
		Handler: func(_ context.Context, _ *pw.NormalizedEvent, _ pw.ProcessInfo) error {
			cancel2()
			return nil
		},
	})
	ev2 := &pw.NormalizedEvent{
		Provider:   pw.ProviderPolar,
		EventID:    "evt_cancel_ok",
		EventType:  "order.paid",
		Kind:       pw.KindPurchase,
		OrderID:    "ord_cancel_2",
		OccurredAt: now,
	}
	res2, err := procOK.ProcessEvent(reqCtx2, ev2)
	if err != nil || res2.Outcome != pw.OutcomeProcessed {
		t.Fatalf("handler success with canceled ctx = (%+v, %v), want processed", res2, err)
	}
	log2, ok := store.GetEventLog(pw.ProviderPolar, "evt_cancel_ok")
	if !ok || log2.Status != pw.EventStatusProcessed {
		t.Fatalf("event after detached MarkProcessed = (%+v, %v), want processed", log2, ok)
	}
}

func TestStripeCumulativeRefundSnapshotsNotDoubleCounted(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	store := pw.NewMemoryStore(pw.WithMemoryClock(func() time.Time { return now }))
	proc := pw.NewProcessor(pw.ProcessorConfig{Store: store, Now: func() time.Time { return now }})

	sendRefund := func(evtID string, amountRefunded int64, full bool) pw.ProcessResult {
		body := fmt.Sprintf(`{
			"id":%q,"type":"charge.refunded","created":%d,
			"data":{"object":{"id":"ch_cum_1","payment_intent":"pi_cum_1","amount":10000,"amount_refunded":%d,"refunded":%t,"currency":"usd"}}
		}`, evtID, now.Unix(), amountRefunded, full)
		res, err := proc.ProcessRaw(ctx, pw.ProviderStripe, nil, []byte(body))
		if err != nil {
			t.Fatalf("ProcessRaw(%s): %v", evtID, err)
		}
		return res
	}

	// 4,000 -> 6,000 cumulative must equal 6,000 (NOT 10,000 full!).
	r1 := sendRefund("evt_cum_1", 4000, false)
	if r1.Tombstone == nil || r1.Tombstone.Full || r1.Tombstone.RefundedCents != 4000 {
		t.Fatalf("after 4000: %+v", r1.Tombstone)
	}
	r2 := sendRefund("evt_cum_2", 6000, false)
	if r2.Tombstone == nil || r2.Tombstone.Full || r2.Tombstone.RefundedCents != 6000 {
		t.Fatalf("after 6000 cumulative: %+v, want Full=false RefundedCents=6000", r2.Tombstone)
	}
	// Out-of-order older 4,000 notification must NOT regress 6,000 or sum to 10,000.
	r3 := sendRefund("evt_cum_3_ooo", 4000, false)
	if r3.Tombstone == nil || r3.Tombstone.Full || r3.Tombstone.RefundedCents != 6000 {
		t.Fatalf("after out-of-order 4000: %+v, want Full=false RefundedCents=6000", r3.Tombstone)
	}
	// Repeated 6,000 notification keeps 6,000.
	r4 := sendRefund("evt_cum_4_rep", 6000, false)
	if r4.Tombstone == nil || r4.Tombstone.Full || r4.Tombstone.RefundedCents != 6000 {
		t.Fatalf("after repeated 6000: %+v, want Full=false RefundedCents=6000", r4.Tombstone)
	}
	// Final 10,000 promotes cleanly to Full=true.
	r5 := sendRefund("evt_cum_5_full", 10000, true)
	if r5.Tombstone == nil || !r5.Tombstone.Full || r5.Tombstone.RefundedCents != 10000 {
		t.Fatalf("after 10000 full: %+v, want Full=true RefundedCents=10000", r5.Tombstone)
	}
}

func TestPaddlePartialRefundsRemainPartialAndAdjustmentLifecycleIdempotent(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	store := pw.NewMemoryStore(pw.WithMemoryClock(func() time.Time { return now }))
	proc := pw.NewProcessor(pw.ProcessorConfig{Store: store, Now: func() time.Time { return now }})

	// 1. Paddle Billing partial refund without original transaction total must remain Full=false.
	pendingAdj := []byte(`{
		"event_id":"evt_pb_pend","event_type":"adjustment.created","occurred_at":"2026-12-10T12:00:00Z",
		"data":{"id":"adj_p1","transaction_id":"txn_p1","action":"refund","type":"partial","status":"pending_approval","currency_code":"USD","totals":{"total":"500"}}
	}`)
	resPend, err := proc.ProcessRaw(ctx, pw.ProviderPaddleBilling, nil, pendingAdj)
	if err != nil || resPend.Outcome != pw.OutcomeIgnored {
		t.Fatalf("pending adjustment = (%+v, %v), want ignored", resPend, err)
	}
	if refunded, tomb, _ := store.IsRefunded(ctx, pw.ProviderPaddleBilling, "txn_p1"); refunded || tomb != nil {
		t.Fatalf("pending adjustment must not record tombstone: (%v, %+v)", refunded, tomb)
	}

	// Rejected adjustment must also be ignored.
	rejectedAdj := []byte(`{
		"event_id":"evt_pb_rej","event_type":"adjustment.updated","occurred_at":"2026-12-10T12:01:00Z",
		"data":{"id":"adj_p1","transaction_id":"txn_p1","action":"refund","type":"partial","status":"rejected","currency_code":"USD","totals":{"total":"500"}}
	}`)
	resRej, err := proc.ProcessRaw(ctx, pw.ProviderPaddleBilling, nil, rejectedAdj)
	if err != nil || resRej.Outcome != pw.OutcomeIgnored {
		t.Fatalf("rejected adjustment = (%+v, %v), want ignored", resRej, err)
	}

	// Approved partial adjustment records 500 with Full=false.
	approvedAdj1 := []byte(`{
		"event_id":"evt_pb_app1","event_type":"adjustment.created","occurred_at":"2026-12-10T12:02:00Z",
		"data":{"id":"adj_p2","transaction_id":"txn_p1","action":"refund","type":"partial","status":"approved","currency_code":"USD","totals":{"total":"500"}}
	}`)
	resApp1, err := proc.ProcessRaw(ctx, pw.ProviderPaddleBilling, nil, approvedAdj1)
	if err != nil || resApp1.Tombstone == nil || resApp1.Tombstone.Full || resApp1.Tombstone.RefundedCents != 500 {
		t.Fatalf("approved partial adjustment 1 = (%+v, %v), want Full=false RefundedCents=500", resApp1.Tombstone, err)
	}

	// Repeated approved notification for SAME adjustment ID (adj_p2) with DIFFERENT event_id must NOT double-count!
	approvedAdj2 := []byte(`{
		"event_id":"evt_pb_app2","event_type":"adjustment.updated","occurred_at":"2026-12-10T12:03:00Z",
		"data":{"id":"adj_p2","transaction_id":"txn_p1","action":"refund","type":"partial","status":"approved","currency_code":"USD","totals":{"total":"500"}}
	}`)
	resApp2, err := proc.ProcessRaw(ctx, pw.ProviderPaddleBilling, nil, approvedAdj2)
	if err != nil || resApp2.Tombstone == nil || resApp2.Tombstone.Full || resApp2.Tombstone.RefundedCents != 500 {
		t.Fatalf("repeated approved adjustment = (%+v, %v), want Full=false RefundedCents=500", resApp2.Tombstone, err)
	}

	// 2. Paddle Classic partial refund without sale_gross must remain Full=false.
	form := url.Values{
		"alert_id":     {"77701"},
		"alert_name":   {"payment_refunded"},
		"order_id":     {"ord_pc_partial"},
		"refund_type":  {"partial"},
		"gross_refund": {"7.50"},
		"currency":     {"USD"},
		"event_time":   {"2026-12-10 12:00:00"},
	}
	resPC, err := proc.ProcessRaw(ctx, pw.ProviderPaddleClassic, nil, []byte(form.Encode()))
	if err != nil || resPC.Tombstone == nil || resPC.Tombstone.Full || resPC.Tombstone.RefundedCents != 750 || resPC.Tombstone.TotalCents != 0 {
		t.Fatalf("paddle classic partial refund = (%+v, %v), want Full=false RefundedCents=750 TotalCents=0", resPC.Tombstone, err)
	}
}

func TestRecentRefundOnOldOrderRecordedWithinDefaultTombstoneWindow(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	store := pw.NewMemoryStore(pw.WithMemoryClock(func() time.Time { return now }))
	proc := pw.NewProcessor(pw.ProcessorConfig{Store: store, Now: func() time.Time { return now }}) // default 7d window

	// Polar: order created 30 days ago, refunded today (envelope timestamp = today).
	polarBody := []byte(`{
		"id":"evt_polar_old_ord_ref","type":"order.refunded",
		"timestamp":"2026-12-10T11:55:00Z",
		"data":{"id":"ord_polar_30d","status":"refunded","total_amount":4900,"refunded_amount":4900,"currency":"usd","created_at":"2026-11-01T10:00:00Z"}
	}`)
	if _, err := proc.ProcessRaw(ctx, pw.ProviderPolar, nil, polarBody); err != nil {
		t.Fatalf("polar old-order refund: %v", err)
	}
	if refunded, _, _ := store.IsRefunded(ctx, pw.ProviderPolar, "ord_polar_30d"); !refunded {
		t.Fatal("polar recent refund on 30-day-old order must be recorded within default tombstone window")
	}

	// LemonSqueezy: order created 30 days ago, updated/refunded today.
	lsBody := []byte(`{
		"meta":{"event_name":"order_refunded","webhook_id":"ls_old_ord_ref"},
		"data":{"id":"9001","type":"orders","attributes":{
			"status":"refunded","total":3900,"refunded_amount":3900,"currency":"USD",
			"created_at":"2026-11-01T10:00:00Z","updated_at":"2026-12-10T11:55:00Z"
		}}
	}`)
	if _, err := proc.ProcessRaw(ctx, pw.ProviderLemonSqueezy, nil, lsBody); err != nil {
		t.Fatalf("ls old-order refund: %v", err)
	}
	if refunded, _, _ := store.IsRefunded(ctx, pw.ProviderLemonSqueezy, "9001"); !refunded {
		t.Fatal("lemonsqueezy recent refund on 30-day-old order must be recorded within default tombstone window")
	}
}

func TestPostgresConcurrentRefundMergesWithDifferentOrderIDsPreserveBothPartials(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	fakeDB := newFakePGXDB()
	store := pw.NewPostgresStore(fakeDB, pw.WithPostgresClock(func() time.Time { return now }))

	var wg sync.WaitGroup
	errs := make(chan error, 2)
	wg.Add(2)
	go func() {
		defer wg.Done()
		_, err := store.RecordRefundTombstone(ctx, pw.RefundTombstone{
			Provider:      pw.ProviderStripe,
			OrderID:       "ord_alias_a",
			Refs:          []string{"ord_alias_a", "pi_shared_99"},
			EventID:       "evt_part_a",
			RefundID:      "re_a",
			Full:          false,
			RefundedCents: 1200,
			TotalCents:    5000,
			Currency:      "USD",
		})
		errs <- err
	}()
	go func() {
		defer wg.Done()
		_, err := store.RecordRefundTombstone(ctx, pw.RefundTombstone{
			Provider:      pw.ProviderStripe,
			OrderID:       "ord_alias_b",
			Refs:          []string{"ord_alias_b", "pi_shared_99"},
			EventID:       "evt_part_b",
			RefundID:      "re_b",
			Full:          false,
			RefundedCents: 1800,
			TotalCents:    5000,
			Currency:      "USD",
		})
		errs <- err
	}()
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent RecordRefundTombstone: %v", err)
		}
	}

	full, tomb, err := store.IsRefunded(ctx, pw.ProviderStripe, "pi_shared_99")
	if err != nil || tomb == nil || full || tomb.RefundedCents != 3000 || len(tomb.PartialEvents) != 2 {
		t.Fatalf("merged tombstone = (full=%v, %+v, err=%v), want full=false RefundedCents=3000 len(PartialEvents)=2", full, tomb, err)
	}
}

func TestStripeCheckoutSetupDelayedAndAsyncSettlementDedup(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	store := pw.NewMemoryStore(pw.WithMemoryClock(func() time.Time { return now }))
	var purchases []string
	proc := pw.NewProcessor(pw.ProcessorConfig{
		Store: store,
		Now:   func() time.Time { return now },
		Handler: func(_ context.Context, ev *pw.NormalizedEvent, _ pw.ProcessInfo) error {
			purchases = append(purchases, ev.EventID+":"+string(ev.Kind))
			return nil
		},
	})

	// 1. Setup mode -> ignored.
	resSetup, err := proc.ProcessRaw(ctx, pw.ProviderStripe, nil, []byte(`{
		"id":"evt_cs_setup","type":"checkout.session.completed","created":1796637600,
		"data":{"object":{"id":"cs_setup_1","mode":"setup","payment_status":"no_payment_required","currency":"usd"}}
	}`))
	if err != nil || resSetup.Outcome != pw.OutcomeIgnored {
		t.Fatalf("setup checkout = (%+v, %v), want ignored", resSetup, err)
	}

	// 2. Delayed payment method (unpaid) -> ignored until async settlement.
	resUnpaid, err := proc.ProcessRaw(ctx, pw.ProviderStripe, nil, []byte(`{
		"id":"evt_cs_unpaid","type":"checkout.session.completed","created":1796637601,
		"data":{"object":{"id":"cs_async_1","mode":"payment","payment_status":"unpaid","amount_total":4900,"currency":"usd"}}
	}`))
	if err != nil || resUnpaid.Outcome != pw.OutcomeIgnored {
		t.Fatalf("unpaid checkout = (%+v, %v), want ignored", resUnpaid, err)
	}

	// 3. Async settlement -> processed ONCE as purchase.
	resAsync, err := proc.ProcessRaw(ctx, pw.ProviderStripe, nil, []byte(`{
		"id":"evt_cs_async_ok","type":"checkout.session.async_payment_succeeded","created":1796637700,
		"data":{"object":{"id":"cs_async_1","mode":"payment","payment_status":"paid","amount_total":4900,"currency":"usd"}}
	}`))
	if err != nil || resAsync.Outcome != pw.OutcomeProcessed {
		t.Fatalf("async settled = (%+v, %v), want processed", resAsync, err)
	}

	// 4. Ordinary paid session + redundant async_payment_succeeded for same session -> fulfilled ONLY ONCE.
	resPaid, err := proc.ProcessRaw(ctx, pw.ProviderStripe, nil, []byte(`{
		"id":"evt_cs_paid_1","type":"checkout.session.completed","created":1796637800,
		"data":{"object":{"id":"cs_paid_1","mode":"payment","payment_status":"paid","amount_total":2900,"currency":"usd"}}
	}`))
	if err != nil || resPaid.Outcome != pw.OutcomeProcessed {
		t.Fatalf("paid checkout = (%+v, %v), want processed", resPaid, err)
	}
	resDupAsync, err := proc.ProcessRaw(ctx, pw.ProviderStripe, nil, []byte(`{
		"id":"evt_cs_paid_async_dup","type":"checkout.session.async_payment_succeeded","created":1796637805,
		"data":{"object":{"id":"cs_paid_1","mode":"payment","payment_status":"paid","amount_total":2900,"currency":"usd"}}
	}`))
	if err != nil || resDupAsync.Outcome != pw.OutcomeDuplicate {
		t.Fatalf("duplicate async settlement = (%+v, %v), want duplicate", resDupAsync, err)
	}

	if len(purchases) != 2 {
		t.Fatalf("expected exactly 2 settled purchases, got %v", purchases)
	}
}

func TestRenewalRefundTombstoneDoesNotBlockFutureLegitimateRenewals(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	store := pw.NewMemoryStore(pw.WithMemoryClock(func() time.Time { return now }))
	var handledRenewals []string
	proc := pw.NewProcessor(pw.ProcessorConfig{
		Store: store,
		Now:   func() time.Time { return now },
		Handler: func(_ context.Context, ev *pw.NormalizedEvent, _ pw.ProcessInfo) error {
			if ev.Kind == pw.KindRenewal {
				handledRenewals = append(handledRenewals, ev.OrderID)
			}
			return nil
		},
	})

	// Refund arrives for invoice in_ren_1 (charge ch_ren_1).
	_, err := proc.ProcessEvent(ctx, &pw.NormalizedEvent{
		Provider:      pw.ProviderStripe,
		EventID:       "evt_ref_ren_1",
		EventType:     "charge.refunded",
		Kind:          pw.KindRefund,
		OrderID:       "ch_ren_1",
		PaymentRefs:   []string{"ch_ren_1", "in_ren_1", "pi_ren_1"},
		AmountCents:   1900,
		RefundedCents: 1900,
		Currency:      "USD",
		OccurredAt:    now,
	})
	if err != nil {
		t.Fatalf("refund renewal 1: %v", err)
	}

	// Delayed KindRenewal for refunded invoice in_ren_1 MUST be tombstoned!
	resBlocked, err := proc.ProcessEvent(ctx, &pw.NormalizedEvent{
		Provider:       pw.ProviderStripe,
		EventID:        "evt_delayed_ren_1",
		EventType:      "invoice.paid",
		Kind:           pw.KindRenewal,
		OrderID:        "in_ren_1",
		SubscriptionID: "sub_ren_1",
		PaymentRefs:    []string{"in_ren_1", "pi_ren_1", "ch_ren_1"},
		AmountCents:    1900,
		Currency:       "USD",
		OccurredAt:     now.Add(-time.Minute),
	})
	if err != nil || resBlocked.Outcome != pw.OutcomeTombstoned {
		t.Fatalf("delayed refunded renewal = (%+v, %v), want tombstoned", resBlocked, err)
	}
	if sub, _ := store.GetSubscriptionState(ctx, pw.ProviderStripe, "sub_ren_1"); sub != nil {
		t.Fatalf("tombstoned renewal must not activate subscription, got %+v", sub)
	}

	// Next month's legitimate renewal (in_ren_2) for SAME subscription processes normally!
	resOK, err := proc.ProcessEvent(ctx, &pw.NormalizedEvent{
		Provider:       pw.ProviderStripe,
		EventID:        "evt_legit_ren_2",
		EventType:      "invoice.paid",
		Kind:           pw.KindRenewal,
		OrderID:        "in_ren_2",
		SubscriptionID: "sub_ren_1",
		PaymentRefs:    []string{"in_ren_2", "pi_ren_2", "ch_ren_2"},
		AmountCents:    1900,
		Currency:       "USD",
		OccurredAt:     now.Add(30 * 24 * time.Hour),
	})
	if err != nil || resOK.Outcome != pw.OutcomeProcessed || len(handledRenewals) != 1 || handledRenewals[0] != "in_ren_2" {
		t.Fatalf("legitimate renewal = (%+v, %v, handled=%v)", resOK, err, handledRenewals)
	}
}

func TestRenewalsPreservePausedAndCancelScheduledAndStaleRenewalStillDeliversPayment(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	t0 := time.Date(2026, 12, 10, 10, 0, 0, 0, time.UTC)
	cancelDate := t0.Add(15 * 24 * time.Hour)
	store := pw.NewMemoryStore(pw.WithMemoryClock(func() time.Time { return t0 }))

	var renewalInfos []pw.ProcessInfo
	proc := pw.NewProcessor(pw.ProcessorConfig{
		Store: store,
		Now:   func() time.Time { return t0 },
		Handler: func(_ context.Context, ev *pw.NormalizedEvent, info pw.ProcessInfo) error {
			if ev.Kind == pw.KindRenewal {
				renewalInfos = append(renewalInfos, info)
			}
			return nil
		},
	})

	// 1. Paused -> Renewal preserves StatePaused while still invoking financial renewal handler!
	_, _ = proc.ProcessEvent(ctx, &pw.NormalizedEvent{
		Provider: pw.ProviderStripe, EventID: "e_p1", EventType: "customer.subscription.paused",
		Kind: pw.KindSubscriptionPaused, SubscriptionID: "sub_paused", Status: "paused", OccurredAt: t0,
	})
	resP, err := proc.ProcessEvent(ctx, &pw.NormalizedEvent{
		Provider: pw.ProviderStripe, EventID: "e_p2", EventType: "invoice.paid",
		Kind: pw.KindRenewal, OrderID: "in_p2", SubscriptionID: "sub_paused", AmountCents: 1900, OccurredAt: t0.Add(time.Minute),
	})
	if err != nil || resP.Outcome != pw.OutcomeProcessed || resP.StateApplied {
		t.Fatalf("paused -> renewal = (%+v, %v), want processed with StateApplied=false", resP, err)
	}
	if sub, _ := store.GetSubscriptionState(ctx, pw.ProviderStripe, "sub_paused"); sub == nil || sub.State != pw.StatePaused {
		t.Fatalf("paused subscription state regressed: %+v", sub)
	}

	// 2. CancelScheduled (with EndsAt) -> Renewal preserves StateCancelScheduled and EndsAt!
	_, _ = proc.ProcessEvent(ctx, &pw.NormalizedEvent{
		Provider: pw.ProviderStripe, EventID: "e_c1", EventType: "customer.subscription.updated",
		Kind: pw.KindSubscriptionCancelScheduled, SubscriptionID: "sub_cs", Status: "active",
		CancelAtPeriodEnd: true, EndsAt: &cancelDate, OccurredAt: t0,
	})
	resCS, err := proc.ProcessEvent(ctx, &pw.NormalizedEvent{
		Provider: pw.ProviderStripe, EventID: "e_c2", EventType: "invoice.paid",
		Kind: pw.KindRenewal, OrderID: "in_c2", SubscriptionID: "sub_cs", AmountCents: 1900, OccurredAt: t0.Add(time.Minute),
	})
	if err != nil || resCS.Outcome != pw.OutcomeProcessed || resCS.StateApplied {
		t.Fatalf("cancel_scheduled -> renewal = (%+v, %v), want processed with StateApplied=false", resCS, err)
	}
	subCS, _ := store.GetSubscriptionState(ctx, pw.ProviderStripe, "sub_cs")
	if subCS == nil || subCS.State != pw.StateCancelScheduled || subCS.EndsAt == nil || !subCS.EndsAt.Equal(cancelDate) {
		t.Fatalf("cancel_scheduled state or EndsAt corrupted: %+v", subCS)
	}

	// 3. Newer subscription update arrives BEFORE older paid renewal invoice -> invoice still delivered ONCE with StateApplied=false!
	_, _ = proc.ProcessEvent(ctx, &pw.NormalizedEvent{
		Provider: pw.ProviderStripe, EventID: "e_u_new", EventType: "customer.subscription.updated",
		Kind: pw.KindSubscriptionUpdated, SubscriptionID: "sub_ooo", Status: "past_due", OccurredAt: t0.Add(5 * time.Minute),
	})
	resOldInv, err := proc.ProcessEvent(ctx, &pw.NormalizedEvent{
		Provider: pw.ProviderStripe, EventID: "e_inv_old", EventType: "invoice.paid",
		Kind: pw.KindRenewal, OrderID: "in_old_1", SubscriptionID: "sub_ooo", AmountCents: 1900, OccurredAt: t0,
	})
	if err != nil || resOldInv.Outcome != pw.OutcomeProcessed || resOldInv.StateApplied {
		t.Fatalf("older renewal invoice = (%+v, %v), want processed with StateApplied=false", resOldInv, err)
	}
	if subOOO, _ := store.GetSubscriptionState(ctx, pw.ProviderStripe, "sub_ooo"); subOOO == nil || subOOO.State != pw.StatePastDue {
		t.Fatalf("newer past_due state regressed: %+v", subOOO)
	}
	if len(renewalInfos) != 3 {
		t.Fatalf("expected all 3 distinct renewal payment callbacks to fire, got %d", len(renewalInfos))
	}
}

func TestMemoryStoreIsRefundedPrioritizesFullTombstoneRegardlessOfRefOrder(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	store := pw.NewMemoryStore()

	_, _ = store.RecordRefundTombstone(ctx, pw.RefundTombstone{
		Provider: pw.ProviderStripe, OrderID: "ord_partial", Refs: []string{"ref_partial"},
		EventID: "e_p", Full: false, RefundedCents: 500, TotalCents: 2000,
	})
	_, _ = store.RecordRefundTombstone(ctx, pw.RefundTombstone{
		Provider: pw.ProviderStripe, OrderID: "ord_full", Refs: []string{"ref_full"},
		EventID: "e_f", Full: true, RefundedCents: 2000, TotalCents: 2000,
	})

	// Both candidate orderings MUST return the full refund tombstone.
	for _, pair := range [][2]string{{"ref_partial", "ref_full"}, {"ref_full", "ref_partial"}} {
		full, tomb, err := store.IsRefunded(ctx, pw.ProviderStripe, pair[0], pair[1])
		if err != nil || !full || tomb == nil || tomb.OrderID != "ord_full" {
			t.Fatalf("IsRefunded(%v) = (full=%v, %+v, %v), want full ord_full", pair, full, tomb, err)
		}
	}
}

func TestDisableTombstoneWindowOverridesConfiguredWindowDirectAndLaravel(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)

	// 1. Direct Processor with explicit positive TombstoneWindow AND DisableTombstoneWindow=true.
	store := pw.NewMemoryStore(pw.WithMemoryClock(func() time.Time { return now }))
	proc := pw.NewProcessor(pw.ProcessorConfig{
		Store:                  store,
		TombstoneWindow:        7 * 24 * time.Hour,
		DisableTombstoneWindow: true,
		Now:                    func() time.Time { return now },
	})
	_, err := proc.ProcessEvent(ctx, &pw.NormalizedEvent{
		Provider: pw.ProviderPolar, EventID: "evt_old_direct", EventType: "order.refunded",
		Kind: pw.KindRefund, OrderID: "ord_old_direct", OccurredAt: now.Add(-60 * 24 * time.Hour),
	})
	if err != nil {
		t.Fatalf("direct old refund: %v", err)
	}
	if refunded, _, _ := store.IsRefunded(ctx, pw.ProviderPolar, "ord_old_direct"); !refunded {
		t.Fatal("DisableTombstoneWindow=true must override explicit TombstoneWindow")
	}

	// 2. Laravel Package.Register initializes TombstoneWindow=7d before user callback sets DisableTombstoneWindow=true.
	storeL := pw.NewMemoryStore(pw.WithMemoryClock(func() time.Time { return now }))
	env := config.NewEnv(map[string]string{
		"APP_ENV":        "testing",
		"APP_KEY":        "base64:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
		"SESSION_DRIVER": "memory",
		"CACHE_STORE":    "memory",
	})
	pkg := pw.New(func(cfg *pw.Config) {
		cfg.Store = storeL
		cfg.DisableTombstoneWindow = true
		cfg.Now = func() time.Time { return now }
	})
	app, err := laravel.New(laravel.Options{
		Env:      env,
		Config:   config.FromEnv(env),
		Packages: []laravel.Package{pkg},
	})
	if err != nil {
		t.Fatalf("laravel.New: %v", err)
	}
	defer app.Close()

	_, err = pkg.Processor().ProcessEvent(ctx, &pw.NormalizedEvent{
		Provider: pw.ProviderPolar, EventID: "evt_old_laravel", EventType: "order.refunded",
		Kind: pw.KindRefund, OrderID: "ord_old_laravel", OccurredAt: now.Add(-60 * 24 * time.Hour),
	})
	if err != nil {
		t.Fatalf("laravel old refund: %v", err)
	}
	if refunded, _, _ := storeL.IsRefunded(ctx, pw.ProviderPolar, "ord_old_laravel"); !refunded {
		t.Fatal("Laravel registration with DisableTombstoneWindow=true must record older refund tombstone")
	}
}

func TestStripeBasilItemPeriodEndAndPauseCollectionActiveState(t *testing.T) {
	t.Parallel()

	// 1. Basil 2025-03-31 item-level current_period_end (multi-item takes latest).
	evBasil, err := pw.NormalizeStripe(nil, []byte(`{
		"id":"evt_basil_1","type":"customer.subscription.updated","created":1796700000,
		"data":{"object":{
			"id":"sub_basil","status":"active","customer":"cus_1",
			"items":{"data":[
				{"id":"si_1","current_period_end":1799000000,"price":{"product":"prod_a","unit_amount":1000}},
				{"id":"si_2","current_period_end":1802000000,"price":{"product":"prod_b","unit_amount":2000}}
			]}
		}}
	}`))
	if err != nil || evBasil.CurrentPeriodEnd == nil || evBasil.CurrentPeriodEnd.Unix() != 1802000000 {
		t.Fatalf("Basil item-level period end = (%+v, %v), want 1802000000", evBasil, err)
	}

	// 2. Active subscription with pause_collection stays KindSubscriptionUpdated / active (not paused).
	evPC, err := pw.NormalizeStripe(nil, []byte(`{
		"id":"evt_pc_1","type":"customer.subscription.updated","created":1796700100,
		"data":{"object":{
			"id":"sub_pc","status":"active","customer":"cus_1",
			"pause_collection":{"behavior":"void"}
		}}
	}`))
	if err != nil || evPC.Kind != pw.KindSubscriptionUpdated || evPC.Status != "active" ||
		evPC.Metadata["pause_collection"] != true || evPC.Metadata["pause_collection_behavior"] != "void" {
		t.Fatalf("pause_collection active sub = (%+v, %v), want updated/active with metadata", evPC, err)
	}
}

func TestUnknownStatusesPeriodReductionAndCompareCursorsLaws(t *testing.T) {
	t.Parallel()

	t1 := time.Date(2026, 12, 10, 10, 0, 0, 0, time.UTC)
	t2 := t1.Add(time.Hour)
	longEnd := t1.Add(60 * 24 * time.Hour)
	shortEnd := t1.Add(30 * 24 * time.Hour)

	// 1. Unknown/missing statuses do not manufacture StateActive.
	if tr := pw.TransitionFromEvent(&pw.NormalizedEvent{
		Kind: pw.KindSubscriptionUpdated, SubscriptionID: "s1", Status: "",
	}); tr != nil {
		t.Fatalf("missing status on updated should return nil transition, got %+v", tr)
	}
	if tr := pw.TransitionFromEvent(&pw.NormalizedEvent{
		Kind: pw.KindSubscriptionUpdated, SubscriptionID: "s1", Status: "future_unknown_status",
	}); tr != nil {
		t.Fatalf("unknown status on updated should return nil transition, got %+v", tr)
	}
	if tr := pw.TransitionFromEvent(&pw.NormalizedEvent{
		Kind: pw.KindSubscriptionCreated, SubscriptionID: "s1", Status: "future_unknown_status",
	}); tr != nil {
		t.Fatalf("unknown status on created should return nil transition, got %+v", tr)
	}

	// 2. Strictly newer authoritative subscription update CAN reduce CurrentPeriodEnd; older cannot.
	cur, ok, _ := pw.ApplySubscriptionTransition(nil, pw.SubscriptionTransition{
		TargetState: pw.StateActive, Kind: pw.KindSubscriptionCreated, OccurredAt: t1, EventID: "e1", CurrentPeriodEnd: &longEnd,
	})
	if !ok {
		t.Fatal("init failed")
	}
	reduced, ok, _ := pw.ApplySubscriptionTransition(&cur, pw.SubscriptionTransition{
		TargetState: pw.StateActive, Kind: pw.KindSubscriptionUpdated, OccurredAt: t2, EventID: "e2", CurrentPeriodEnd: &shortEnd,
	})
	if !ok || reduced.CurrentPeriodEnd == nil || !reduced.CurrentPeriodEnd.Equal(shortEnd) {
		t.Fatalf("strictly newer period reduction failed: (%+v, %v)", reduced, ok)
	}
	// Out-of-order older update with shorter period is rejected.
	if _, ok, _ := pw.ApplySubscriptionTransition(&cur, pw.SubscriptionTransition{
		TargetState: pw.StateActive, Kind: pw.KindSubscriptionUpdated, OccurredAt: t1.Add(-time.Minute), EventID: "e3", CurrentPeriodEnd: &shortEnd,
	}); ok {
		t.Fatal("older out-of-order period reduction must be rejected")
	}

	// 3. CompareCursors reflexivity, antisymmetry, transitivity across legacy and non-legacy records.
	recs := []pw.SubscriptionRecord{
		{State: pw.StateRevoked, ChangedAt: t1, Rank: pw.StateRank(pw.StateRevoked), Restriction: pw.RestrictionLevel(pw.StateRevoked), EventID: "a", LegacyBaseline: false},
		{State: pw.StateActive, ChangedAt: t2, Rank: pw.StateRank(pw.StateActive), Restriction: pw.RestrictionLevel(pw.StateActive), EventID: "b", LegacyBaseline: true},
		{State: pw.StateCanceled, ChangedAt: t2, Rank: pw.StateRank(pw.StateCanceled), Restriction: pw.RestrictionLevel(pw.StateCanceled), EventID: "c", LegacyBaseline: false},
	}
	for i, a := range recs {
		if pw.CompareCursors(a, a) != 0 {
			t.Fatalf("reflexivity failed for %d", i)
		}
		for j, b := range recs {
			ab := pw.CompareCursors(a, b)
			ba := pw.CompareCursors(b, a)
			if ab != -ba {
				t.Fatalf("antisymmetry failed for (%d,%d): %d vs %d", i, j, ab, ba)
			}
			for k, c := range recs {
				if ab > 0 && pw.CompareCursors(b, c) > 0 && pw.CompareCursors(a, c) <= 0 {
					t.Fatalf("transitivity failed for (%d,%d,%d)", i, j, k)
				}
			}
		}
	}
}

func TestStrictMonetaryParsingPrecisionOverflowAndCurrencies(t *testing.T) {
	t.Parallel()

	// Valid JPY (0 decimals), KWD (3 decimals), and zero USD.
	evJPY, err := pw.NormalizePaddleClassic(url.Values{
		"alert_id": {"1"}, "alert_name": {"payment_succeeded"}, "order_id": {"o1"}, "sale_gross": {"1500"}, "currency": {"JPY"},
	})
	if err != nil || evJPY.AmountCents != 1500 {
		t.Fatalf("JPY = (%+v, %v), want 1500", evJPY, err)
	}
	evKWD, err := pw.NormalizePaddleClassic(url.Values{
		"alert_id": {"2"}, "alert_name": {"payment_succeeded"}, "order_id": {"o2"}, "sale_gross": {"1.250"}, "currency": {"KWD"},
	})
	if err != nil || evKWD.AmountCents != 1250 {
		t.Fatalf("KWD = (%+v, %v), want 1250", evKWD, err)
	}
	evZero, err := pw.NormalizePaddleClassic(url.Values{
		"alert_id": {"3"}, "alert_name": {"payment_succeeded"}, "order_id": {"o3"}, "sale_gross": {"0.00"}, "currency": {"USD"},
	})
	if err != nil || evZero.AmountCents != 0 {
		t.Fatalf("zero USD = (%+v, %v), want 0", evZero, err)
	}

	// Reject excessive fractional precision, malformed strings, and overflow.
	for _, bad := range []struct {
		amt string
		cur string
	}{
		{"14.999", "USD"},
		{"100.5", "JPY"},
		{"12.ab", "USD"},
		{"999999999999999999999.00", "USD"},
	} {
		_, err := pw.NormalizePaddleClassic(url.Values{
			"alert_id": {"4"}, "alert_name": {"payment_succeeded"}, "order_id": {"o4"}, "sale_gross": {bad.amt}, "currency": {bad.cur},
		})
		if !errors.Is(err, pw.ErrInvalidPayload) {
			t.Fatalf("NormalizePaddleClassic(%q %s) err = %v, want ErrInvalidPayload", bad.amt, bad.cur, err)
		}
	}

	// Reject Paddle Billing overflowing/malformed minor-unit strings.
	_, err = pw.NormalizePaddleBilling(nil, []byte(`{
		"event_id":"e_ov","event_type":"transaction.completed","occurred_at":"2026-12-10T12:00:00Z",
		"data":{"id":"txn_ov","currency_code":"USD","details":{"totals":{"total":"99999999999999999999999999"}}}
	}`))
	if !errors.Is(err, pw.ErrInvalidPayload) {
		t.Fatalf("paddle billing overflow err = %v, want ErrInvalidPayload", err)
	}

	// Reject Stripe fractional amount.
	_, err = pw.NormalizeStripe(nil, []byte(`{
		"id":"evt_frac","type":"charge.refunded","created":1796700000,
		"data":{"object":{"id":"ch_f","amount":2900.5,"amount_refunded":1000,"currency":"usd"}}
	}`))
	if !errors.Is(err, pw.ErrInvalidPayload) {
		t.Fatalf("stripe fractional amount err = %v, want ErrInvalidPayload", err)
	}
}

func TestReentrantCallbackMutableArgsAndSnapshotPointerIsolation(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	store := pw.NewMemoryStore(pw.WithMemoryClock(func() time.Time { return now }))

	// 1. Reentrant ProcessEvent for same subscription inside callback does NOT deadlock!
	var proc *pw.Processor
	var reentrantDone atomic.Bool
	proc = pw.NewProcessor(pw.ProcessorConfig{
		Store: store,
		Now:   func() time.Time { return now },
		Handler: func(ctx context.Context, ev *pw.NormalizedEvent, info pw.ProcessInfo) error {
			// Also mutate callback arguments to verify finalization & persistence isolation!
			origEventID := ev.EventID
			ev.EventID = "mutated_event_id"
			ev.SubscriptionID = "mutated_sub_id"
			if info.Subscription != nil {
				info.Subscription.State = pw.StateRevoked
			}

			if origEventID == "evt_outer" {
				_, err := proc.ProcessEvent(ctx, &pw.NormalizedEvent{
					Provider:       pw.ProviderStripe,
					EventID:        "evt_inner",
					EventType:      "customer.subscription.updated",
					Kind:           pw.KindSubscriptionUpdated,
					SubscriptionID: "sub_reent",
					Status:         "past_due",
					OccurredAt:     now.Add(time.Minute),
				})
				if err != nil {
					return err
				}
				reentrantDone.Store(true)
			}
			return nil
		},
	})

	done := make(chan error, 1)
	go func() {
		_, err := proc.ProcessEvent(ctx, &pw.NormalizedEvent{
			Provider:       pw.ProviderStripe,
			EventID:        "evt_outer",
			EventType:      "customer.subscription.created",
			Kind:           pw.KindSubscriptionCreated,
			SubscriptionID: "sub_reent",
			Status:         "active",
			OccurredAt:     now,
		})
		done <- err
	}()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("reentrant ProcessEvent failed: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("reentrant ProcessEvent deadlocked")
	}

	if !reentrantDone.Load() {
		t.Fatal("inner reentrant event did not complete")
	}
	// Original claims must be finalized despite handler mutating EventID/SubscriptionID/State!
	logOuter, ok := store.GetEventLog(pw.ProviderStripe, "evt_outer")
	if !ok || logOuter.Status != pw.EventStatusProcessed {
		t.Fatalf("evt_outer log = (%+v, %v), want processed", logOuter, ok)
	}
	sub, err := store.GetSubscriptionState(ctx, pw.ProviderStripe, "sub_reent")
	if err != nil || sub == nil || sub.State != pw.StatePastDue {
		t.Fatalf("sub_reent state = (%+v, %v), want past_due (not mutated revoked)", sub, err)
	}

	// 2. MemoryStore timestamp pointer isolation under -race.
	pe := now.Add(30 * 24 * time.Hour)
	mod := now
	end := now.Add(15 * 24 * time.Hour)
	origRec := pw.SubscriptionRecord{
		State: pw.StateActive, ChangedAt: now, ModifiedAt: &mod, CurrentPeriodEnd: &pe, EndsAt: &end,
	}
	if err := store.SaveSubscriptionState(ctx, pw.ProviderStripe, "sub_iso", origRec); err != nil {
		t.Fatalf("SaveSubscriptionState: %v", err)
	}
	// Mutate input pointers after save.
	pe = pe.Add(99 * time.Hour)
	mod = mod.Add(99 * time.Hour)
	end = end.Add(99 * time.Hour)

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			got, _ := store.GetSubscriptionState(ctx, pw.ProviderStripe, "sub_iso")
			if got != nil && got.CurrentPeriodEnd != nil {
				*got.CurrentPeriodEnd = got.CurrentPeriodEnd.Add(24 * time.Hour)
			}
		}()
	}
	wg.Wait()

	check, _ := store.GetSubscriptionState(ctx, pw.ProviderStripe, "sub_iso")
	wantPE := now.Add(30 * 24 * time.Hour)
	if check == nil || check.CurrentPeriodEnd == nil || !check.CurrentPeriodEnd.Equal(wantPE) {
		t.Fatalf("stored CurrentPeriodEnd mutated: got %v, want %v", check.CurrentPeriodEnd, wantPE)
	}
}

func TestPostgresConflictDifferentNamespacesMissingEventAndMalformedJSONB(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	fakeDB := newFakePGXDB()
	storeA := pw.NewPostgresStore(fakeDB, pw.WithLockNamespace("ns_a"), pw.WithPostgresClock(func() time.Time { return now }))
	storeB := pw.NewPostgresStore(fakeDB, pw.WithLockNamespace("ns_b"), pw.WithPostgresClock(func() time.Time { return now }))

	ev := &pw.NormalizedEvent{
		Provider:   pw.ProviderPolar,
		EventID:    "evt_ns_race",
		EventType:  "order.paid",
		Kind:       pw.KindPurchase,
		OrderID:    "ord_ns",
		RawPayload: []byte(`{"id":"evt_ns_race"}`),
		OccurredAt: now,
	}
	acqA, err := storeA.Acquire(ctx, ev)
	if err != nil || !acqA.Acquired {
		t.Fatalf("storeA Acquire = (%+v, %v)", acqA, err)
	}
	// StoreB with different lock namespace hits existing row / ON CONFLICT DO NOTHING -> InProgress (NOT Acquired!).
	acqB, err := storeB.Acquire(ctx, ev)
	if err != nil || acqB.Acquired || !acqB.InProgress {
		t.Fatalf("storeB Acquire = (%+v, %v), want InProgress", acqB, err)
	}

	// MarkProcessed / MarkFailed on missing event must return ErrEventNotFound!
	if err := storeA.MarkProcessed(ctx, pw.ProviderPolar, "evt_does_not_exist"); !errors.Is(err, pw.ErrEventNotFound) {
		t.Fatalf("MarkProcessed missing err = %v, want ErrEventNotFound", err)
	}
	if err := storeA.MarkFailed(ctx, pw.ProviderPolar, "evt_does_not_exist", errors.New("x")); !errors.Is(err, pw.ErrEventNotFound) {
		t.Fatalf("MarkFailed missing err = %v, want ErrEventNotFound", err)
	}

	// Incompatible JSONB in partial_events must return decoding error and NOT overwrite stored record!
	fakeDB.mu.Lock()
	fakeDB.tombstones["stripe:ch_badjson"] = pw.RefundTombstone{
		Provider: pw.ProviderStripe, OrderID: "ch_badjson", Refs: []string{"ch_badjson"},
		RefundedCents: 1000, TotalCents: 5000,
	}
	fakeDB.rawPartials["stripe:ch_badjson"] = []byte(`{"unexpected":"object_instead_of_array"}`)
	fakeDB.mu.Unlock()

	_, err = storeA.RecordRefundTombstone(ctx, pw.RefundTombstone{
		Provider: pw.ProviderStripe, OrderID: "ch_badjson", EventID: "evt_new_part",
		RefundedCents: 500, TotalCents: 5000,
	})
	if err == nil {
		t.Fatal("expected decoding error for incompatible partial_events JSONB")
	}
	fakeDB.mu.Lock()
	unchanged := fakeDB.tombstones["stripe:ch_badjson"].RefundedCents == 1000
	fakeDB.mu.Unlock()
	if !unchanged {
		t.Fatal("corrupted tombstone record should not have been overwritten")
	}
}

func TestMemoryStoreBoundedRetentionAndRawPayloadOptOut(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	var mu sync.Mutex
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	store := pw.NewMemoryStore(
		pw.WithMemoryClock(func() time.Time {
			mu.Lock()
			defer mu.Unlock()
			return now
		}),
		pw.WithMemoryEventRetention(time.Hour),
		pw.WithMemoryMaxEvents(3),
		pw.WithMemoryStoreRawPayload(false),
	)

	makeEv := func(id, body string) *pw.NormalizedEvent {
		return &pw.NormalizedEvent{
			Provider: pw.ProviderPolar, EventID: id, EventType: "order.paid",
			Kind: pw.KindPurchase, OrderID: "ord_" + id, RawPayload: []byte(body), OccurredAt: now,
		}
	}

	// Active in-flight claim e_active must NEVER be evicted.
	if _, err := store.Acquire(ctx, makeEv("e_active", `{"a":1}`)); err != nil {
		t.Fatalf("acquire e_active: %v", err)
	}
	// Verify raw payload not stored while PayloadHash collision detection still works!
	recActive, ok := store.GetEventLog(pw.ProviderPolar, "e_active")
	if !ok || len(recActive.RawPayload) != 0 || recActive.PayloadHash == "" {
		t.Fatalf("raw payload opt-out = (%+v, %v), want empty RawPayload with non-empty PayloadHash", recActive, ok)
	}
	if _, err := store.Acquire(ctx, makeEv("e_active", `{"a":999}`)); !errors.Is(err, pw.ErrEventCollision) {
		t.Fatalf("collision detection with raw payload disabled err = %v, want ErrEventCollision", err)
	}

	// Add 3 completed events -> maxEvents=3 evicts oldest completed while keeping e_active!
	for i := 1; i <= 3; i++ {
		mu.Lock()
		now = now.Add(time.Minute)
		mu.Unlock()
		id := fmt.Sprintf("e_done_%d", i)
		if _, err := store.Acquire(ctx, makeEv(id, fmt.Sprintf(`{"i":%d}`, i))); err != nil {
			t.Fatalf("acquire %s: %v", id, err)
		}
		if err := store.MarkProcessed(ctx, pw.ProviderPolar, id); err != nil {
			t.Fatalf("mark %s: %v", id, err)
		}
	}
	// Trigger eviction via next Acquire.
	mu.Lock()
	now = now.Add(time.Minute)
	mu.Unlock()
	if _, err := store.Acquire(ctx, makeEv("e_done_4", `{"i":4}`)); err != nil {
		t.Fatalf("acquire e_done_4: %v", err)
	}
	if _, exists := store.GetEventLog(pw.ProviderPolar, "e_active"); !exists {
		t.Fatal("active unexpired processing claim must not be evicted")
	}
	if _, exists := store.GetEventLog(pw.ProviderPolar, "e_done_1"); exists {
		t.Fatal("oldest completed event e_done_1 should have been evicted by maxEvents cap")
	}
}
