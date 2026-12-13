package paymentwebhooks_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"reflect"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	laravel "go.laravel.com"
	"go.laravel.com/config"
	"go.laravel.com/routing"
	"go.laravel.com/web"

	pw "github.com/kitze/laravel-go-payment-webhooks"
)

// =============================================================================
// 1. Multi-Provider Normalization Tests (Polar, Stripe, LemonSqueezy, Paddle)
// =============================================================================

func TestNormalizePolarEvents(t *testing.T) {
	t.Parallel()

	hdr := http.Header{"Webhook-Id": []string{"wh_polar_1"}}

	// Purchase
	ev, err := pw.Normalize(pw.ProviderPolar, hdr, []byte(`{
		"type":"order.paid",
		"timestamp":"2026-12-01T10:00:00Z",
		"data":{
			"id":"ord_p1","billing_reason":"purchase","product_id":"prod_p1",
			"customer_id":"cus_p1","total_amount":4900,"currency":"usd",
			"customer":{"id":"cus_p1","email":"buyer@polar.test","external_id":"u_1"},
			"created_at":"2026-12-01T10:00:00Z"
		}
	}`))
	if err != nil {
		t.Fatalf("polar order.paid: %v", err)
	}
	if ev.Provider != pw.ProviderPolar || ev.Kind != pw.KindPurchase || ev.EventID != "wh_polar_1" ||
		ev.OrderID != "ord_p1" || ev.CustomerEmail != "buyer@polar.test" || ev.AmountCents != 4900 || ev.Currency != "USD" {
		t.Fatalf("unexpected polar purchase: %+v", ev)
	}

	// Renewal
	evRen, err := pw.NormalizePolar(http.Header{"Webhook-Id": []string{"wh_polar_2"}}, []byte(`{
		"type":"order.paid",
		"data":{
			"id":"ord_p2","subscription_id":"sub_p1","billing_reason":"subscription_cycle",
			"product_id":"prod_p1","total_amount":1900,"currency":"eur",
			"customer":{"email":"buyer@polar.test"},
			"subscription":{"current_period_end":"2027-01-01T00:00:00Z"}
		}
	}`))
	if err != nil || evRen.Kind != pw.KindRenewal || evRen.SubscriptionID != "sub_p1" || evRen.CurrentPeriodEnd == nil || evRen.Currency != "EUR" {
		t.Fatalf("unexpected polar renewal: (%+v, %v)", evRen, err)
	}

	// Partial & full refund
	evPart, err := pw.NormalizePolar(nil, []byte(`{
		"id":"evt_pr1","type":"order.refunded",
		"data":{"id":"ord_p1","status":"partially_refunded","total_amount":4900,"refunded_amount":1500,"currency":"usd"}
	}`))
	if err != nil || evPart.Kind != pw.KindPartialRefund || evPart.RefundedCents != 1500 {
		t.Fatalf("unexpected polar partial refund: (%+v, %v)", evPart, err)
	}
	evFull, err := pw.NormalizePolar(nil, []byte(`{
		"id":"evt_pr2","type":"order.refunded",
		"data":{"id":"ord_p1","status":"refunded","total_amount":4900,"refunded_amount":4900,"currency":"usd"}
	}`))
	if err != nil || evFull.Kind != pw.KindRefund || evFull.RefundedCents != 4900 {
		t.Fatalf("unexpected polar full refund: (%+v, %v)", evFull, err)
	}

	// Subscription cancel_scheduled, uncanceled (resumed), revoked (expired)
	evCancelSched, err := pw.NormalizePolar(nil, []byte(`{
		"id":"evt_ps1","type":"subscription.canceled",
		"data":{"id":"sub_p1","status":"active","cancel_at_period_end":true,"ends_at":"2027-01-01T00:00:00Z","modified_at":"2026-12-02T10:00:00Z"}
	}`))
	if err != nil || evCancelSched.Kind != pw.KindSubscriptionCancelScheduled || !evCancelSched.CancelAtPeriodEnd {
		t.Fatalf("unexpected polar cancel scheduled: (%+v, %v)", evCancelSched, err)
	}
	evResume, err := pw.NormalizePolar(nil, []byte(`{
		"id":"evt_ps2","type":"subscription.uncanceled",
		"data":{"id":"sub_p1","status":"active","cancel_at_period_end":false,"modified_at":"2026-12-03T10:00:00Z"}
	}`))
	if err != nil || evResume.Kind != pw.KindSubscriptionResumed {
		t.Fatalf("unexpected polar resumed: (%+v, %v)", evResume, err)
	}
	evRevoked, err := pw.NormalizePolar(nil, []byte(`{
		"id":"evt_ps3","type":"subscription.revoked",
		"data":{"id":"sub_p1","status":"revoked","modified_at":"2026-12-04T10:00:00Z"}
	}`))
	if err != nil || evRevoked.Kind != pw.KindSubscriptionExpired || evRevoked.Status != "revoked" {
		t.Fatalf("unexpected polar revoked: (%+v, %v)", evRevoked, err)
	}
}

func TestNormalizeStripeEvents(t *testing.T) {
	t.Parallel()

	// Checkout session purchase with payment refs
	ev, err := pw.Normalize(pw.ProviderStripe, nil, []byte(`{
		"id":"evt_st_1","type":"checkout.session.completed","created":1796637600,
		"data":{"object":{
			"id":"cs_1","mode":"payment","payment_status":"paid","amount_total":2900,"currency":"usd",
			"customer":"cus_1","customer_details":{"email":"stripe@test.dev"},
			"payment_intent":"pi_1","invoice":"in_1",
			"line_items":{"data":[{"price":{"product":"prod_s1"}}]}
		}}
	}`))
	if err != nil || ev.Kind != pw.KindPurchase || ev.OrderID != "cs_1" || ev.ProductID != "prod_s1" || len(ev.PaymentRefs) != 3 {
		t.Fatalf("unexpected stripe checkout: (%+v, %v)", ev, err)
	}

	// Invoice paid renewal with 2025+ parent.subscription_details
	evInv, err := pw.NormalizeStripe(nil, []byte(`{
		"id":"evt_st_2","type":"invoice.paid","created":1796700000,
		"data":{"object":{
			"id":"in_2","billing_reason":"subscription_cycle","amount_paid":1900,"currency":"usd",
			"customer":"cus_1","customer_email":"stripe@test.dev","payment_intent":"pi_2",
			"parent":{"subscription_details":{"subscription":"sub_s1"}},
			"lines":{"data":[{"period":{"end":1799292000},"price":{"product":"prod_s1"}}]}
		}}
	}`))
	if err != nil || evInv.Kind != pw.KindRenewal || evInv.SubscriptionID != "sub_s1" || evInv.CurrentPeriodEnd == nil {
		t.Fatalf("unexpected stripe invoice renewal: (%+v, %v)", evInv, err)
	}

	// Charge partial refund vs full refund
	evPart, err := pw.NormalizeStripe(nil, []byte(`{
		"id":"evt_st_3","type":"charge.refunded","created":1796700100,
		"data":{"object":{"id":"ch_1","payment_intent":"pi_1","amount":2900,"amount_refunded":1000,"refunded":false,"currency":"usd"}}
	}`))
	if err != nil || evPart.Kind != pw.KindPartialRefund || evPart.RefundedCents != 1000 {
		t.Fatalf("unexpected stripe partial refund: (%+v, %v)", evPart, err)
	}
	evFull, err := pw.NormalizeStripe(nil, []byte(`{
		"id":"evt_st_4","type":"charge.refunded","created":1796700200,
		"data":{"object":{"id":"ch_1","payment_intent":"pi_1","amount":2900,"amount_refunded":2900,"refunded":true,"currency":"usd"}}
	}`))
	if err != nil || evFull.Kind != pw.KindRefund || evFull.RefundedCents != 2900 {
		t.Fatalf("unexpected stripe full refund: (%+v, %v)", evFull, err)
	}

	// Dispute + subscription paused/resumed/deleted
	evDisp, err := pw.NormalizeStripe(nil, []byte(`{
		"id":"evt_st_5","type":"charge.dispute.created","created":1796700300,
		"data":{"object":{"id":"dp_1","charge":"ch_1","payment_intent":"pi_1","amount":2900,"currency":"usd","reason":"fraudulent","status":"needs_response"}}
	}`))
	if err != nil || evDisp.Kind != pw.KindDispute || evDisp.OrderID != "ch_1" {
		t.Fatalf("unexpected stripe dispute: (%+v, %v)", evDisp, err)
	}

	evPaused, err := pw.NormalizeStripe(nil, []byte(`{
		"id":"evt_st_6","type":"customer.subscription.paused","created":1796700400,
		"data":{"object":{"id":"sub_s1","status":"paused","customer":"cus_1"}}
	}`))
	if err != nil || evPaused.Kind != pw.KindSubscriptionPaused {
		t.Fatalf("unexpected stripe paused: (%+v, %v)", evPaused, err)
	}
	evDel, err := pw.NormalizeStripe(nil, []byte(`{
		"id":"evt_st_7","type":"customer.subscription.deleted","created":1796700500,
		"data":{"object":{"id":"sub_s1","status":"canceled","customer":"cus_1"}}
	}`))
	if err != nil || evDel.Kind != pw.KindSubscriptionExpired {
		t.Fatalf("unexpected stripe deleted: (%+v, %v)", evDel, err)
	}
}

func TestNormalizeLemonSqueezyEvents(t *testing.T) {
	t.Parallel()

	ev, err := pw.Normalize(pw.ProviderLemonSqueezy, nil, []byte(`{
		"meta":{"event_name":"order_created","custom_data":{"user_id":"u_42"}},
		"data":{"id":"1001","type":"orders","attributes":{
			"store_id":55,"customer_id":77,"user_email":"ls@test.dev","total":3900,"currency":"USD",
			"created_at":"2026-12-01T08:00:00.000000Z","updated_at":"2026-12-01T08:00:01.000000Z",
			"first_order_item":{"product_id":900,"variant_id":901,"product_name":"Starter Kit"}
		}}
	}`))
	if err != nil || ev.Kind != pw.KindPurchase || ev.OrderID != "1001" || ev.ProductID != "900" || ev.CustomerEmail != "ls@test.dev" || ev.Metadata["user_id"] != "u_42" {
		t.Fatalf("unexpected LS order_created: (%+v, %v)", ev, err)
	}

	evPart, err := pw.NormalizeLemonSqueezy(nil, []byte(`{
		"meta":{"event_name":"order_refunded","webhook_id":"ls_wh_2"},
		"data":{"id":"1001","type":"orders","attributes":{"status":"partial_refund","total":3900,"refunded_amount":1000,"currency":"usd"}}
	}`))
	if err != nil || evPart.Kind != pw.KindPartialRefund || evPart.EventID != "ls_wh_2" || evPart.RefundedCents != 1000 {
		t.Fatalf("unexpected LS partial refund: (%+v, %v)", evPart, err)
	}

	evSub, err := pw.NormalizeLemonSqueezy(nil, []byte(`{
		"meta":{"event_name":"subscription_expired"},
		"data":{"id":"sub_ls_1","type":"subscriptions","attributes":{"order_id":1001,"status":"expired","updated_at":"2026-12-05T00:00:00Z"}}
	}`))
	if err != nil || evSub.Kind != pw.KindSubscriptionExpired || evSub.SubscriptionID != "sub_ls_1" {
		t.Fatalf("unexpected LS subscription_expired: (%+v, %v)", evSub, err)
	}
}

func TestNormalizePaddleClassicAndBillingEvents(t *testing.T) {
	t.Parallel()

	// Paddle Classic form-encoded subscription renewal
	form := url.Values{
		"alert_id":                {"00098765"},
		"alert_name":              {"subscription_payment_succeeded"},
		"subscription_id":         {"551122"},
		"subscription_plan_id":    {"784913"},
		"subscription_payment_id": {"881199"},
		"initial_payment":         {"0"},
		"sale_gross":              {"15.00"},
		"currency":                {"USD"},
		"email":                   {"paddle@classic.test"},
		"event_time":              {"2026-12-01 12:30:00"},
		"next_bill_date":          {"2027-01-01"},
		"passthrough":             {`{"userId":"usr_9"}`},
	}
	evClassic, err := pw.Normalize(pw.ProviderPaddle, http.Header{"Content-Type": []string{"application/x-www-form-urlencoded"}}, []byte(form.Encode()))
	if err != nil {
		t.Fatalf("paddle classic renewal: %v", err)
	}
	if evClassic.Provider != pw.ProviderPaddleClassic || evClassic.Kind != pw.KindRenewal || evClassic.EventID != "98765" ||
		evClassic.SubscriptionID != "551122" || evClassic.AmountCents != 1500 || evClassic.Metadata["userId"] != "usr_9" {
		t.Fatalf("unexpected paddle classic renewal: %+v", evClassic)
	}

	// Paddle Classic partial refund
	refForm := url.Values{
		"alert_id":     {"98766"},
		"alert_name":   {"payment_refunded"},
		"order_id":     {"ord_pc_1"},
		"refund_type":  {"partial"},
		"gross_refund": {"7.50"},
		"currency":     {"EUR"},
		"event_time":   {"2026-12-02 09:00:00"},
	}
	evClassicRef, err := pw.NormalizePaddleClassic(refForm)
	if err != nil || evClassicRef.Kind != pw.KindPartialRefund || evClassicRef.RefundedCents != 750 || evClassicRef.Currency != "EUR" {
		t.Fatalf("unexpected paddle classic partial refund: (%+v, %v)", evClassicRef, err)
	}

	// Paddle Billing v2 JSON auto-detected via ProviderPaddle
	evBill, err := pw.Normalize(pw.ProviderPaddle, http.Header{"Content-Type": []string{"application/json"}}, []byte(`{
		"event_id":"evt_pb_1",
		"event_type":"transaction.completed",
		"occurred_at":"2026-12-03T11:00:00.000000Z",
		"data":{
			"id":"txn_1","subscription_id":"sub_pb_1","origin":"subscription_recurring",
			"customer_id":"ctm_1","currency_code":"USD",
			"details":{"totals":{"total":"2900"}},
			"items":[{"price":{"id":"pri_1","product_id":"pro_1"}}],
			"custom_data":{"org":"kitze"}
		}
	}`))
	if err != nil || evBill.Provider != pw.ProviderPaddleBilling || evBill.Kind != pw.KindRenewal || evBill.AmountCents != 2900 || evBill.ProductID != "pro_1" {
		t.Fatalf("unexpected paddle billing transaction: (%+v, %v)", evBill, err)
	}

	// Paddle Billing adjustment refund + chargeback
	evAdjRef, err := pw.NormalizePaddleBilling(nil, []byte(`{
		"event_id":"evt_pb_2","event_type":"adjustment.created","occurred_at":"2026-12-03T12:00:00Z",
		"data":{"id":"adj_1","transaction_id":"txn_1","action":"refund","type":"full","currency_code":"USD","totals":{"total":"2900"}}
	}`))
	if err != nil || evAdjRef.Kind != pw.KindRefund || evAdjRef.OrderID != "txn_1" || evAdjRef.RefundedCents != 2900 {
		t.Fatalf("unexpected paddle billing refund: (%+v, %v)", evAdjRef, err)
	}
	evAdjCB, err := pw.NormalizePaddleBilling(nil, []byte(`{
		"event_id":"evt_pb_3","event_type":"adjustment.created","occurred_at":"2026-12-03T13:00:00Z",
		"data":{"id":"adj_2","transaction_id":"txn_1","action":"chargeback","currency_code":"USD","totals":{"total":"2900"}}
	}`))
	if err != nil || evAdjCB.Kind != pw.KindDispute {
		t.Fatalf("unexpected paddle billing chargeback: (%+v, %v)", evAdjCB, err)
	}

	// Paddle Billing scheduled cancel + paused + resumed + canceled
	evSched, err := pw.NormalizePaddleBilling(nil, []byte(`{
		"event_id":"evt_pb_4","event_type":"subscription.updated","occurred_at":"2026-12-04T10:00:00Z",
		"data":{"id":"sub_pb_1","status":"active","scheduled_change":{"action":"cancel","effective_at":"2027-01-01T00:00:00Z"}}
	}`))
	if err != nil || evSched.Kind != pw.KindSubscriptionCancelScheduled || !evSched.CancelAtPeriodEnd || evSched.EndsAt == nil {
		t.Fatalf("unexpected paddle billing scheduled cancel: (%+v, %v)", evSched, err)
	}
}

// =============================================================================
// 2. Monotonic Subscription State Machine Matrix & Out-of-Order Tests
// =============================================================================

func TestMonotonicSubscriptionStateMachine(t *testing.T) {
	t.Parallel()

	t0 := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	t1 := t0.Add(1 * time.Minute)
	t2 := t0.Add(2 * time.Minute)
	t3 := t0.Add(3 * time.Minute)
	t4 := t0.Add(4 * time.Minute)
	t5 := t0.Add(5 * time.Minute)
	t6 := t0.Add(6 * time.Minute)
	period1 := t0.Add(30 * 24 * time.Hour)
	period2 := t0.Add(60 * 24 * time.Hour)

	// 1. incomplete -> trialing -> active
	cur, ok, _ := pw.ApplySubscriptionTransition(nil, pw.SubscriptionTransition{
		TargetState: pw.StateIncomplete, Kind: pw.KindSubscriptionCreated, OccurredAt: t0, EventID: "e0",
	})
	if !ok || cur.State != pw.StateIncomplete {
		t.Fatalf("init incomplete = (%+v, %v)", cur, ok)
	}
	cur, ok, _ = pw.ApplySubscriptionTransition(&cur, pw.SubscriptionTransition{
		TargetState: pw.StateTrialing, Kind: pw.KindSubscriptionUpdated, OccurredAt: t0, EventID: "e1",
	})
	if !ok || cur.State != pw.StateTrialing {
		t.Fatalf("same-ts rank upgrade to trialing failed: (%+v, %v)", cur, ok)
	}
	cur, ok, _ = pw.ApplySubscriptionTransition(&cur, pw.SubscriptionTransition{
		TargetState: pw.StateActive, Kind: pw.KindSubscriptionUpdated, OccurredAt: t1, EventID: "e2", CurrentPeriodEnd: &period1,
	})
	if !ok || cur.State != pw.StateActive {
		t.Fatalf("trialing -> active failed: (%+v, %v)", cur, ok)
	}

	// 2. Never regress active -> trialing or active -> incomplete even on newer timestamp!
	if _, ok, reason := pw.ApplySubscriptionTransition(&cur, pw.SubscriptionTransition{
		TargetState: pw.StateTrialing, Kind: pw.KindSubscriptionUpdated, OccurredAt: t2, EventID: "e_bad_trial",
	}); ok {
		t.Fatalf("active must not regress to trialing (reason=%s)", reason)
	}
	if _, ok, _ := pw.ApplySubscriptionTransition(&cur, pw.SubscriptionTransition{
		TargetState: pw.StateIncomplete, Kind: pw.KindSubscriptionCreated, OccurredAt: t2, EventID: "e_bad_inc",
	}); ok {
		t.Fatal("active must not regress to incomplete")
	}

	// 3. active -> past_due -> active (renewal recovery)
	cur, ok, _ = pw.ApplySubscriptionTransition(&cur, pw.SubscriptionTransition{
		TargetState: pw.StatePastDue, Kind: pw.KindSubscriptionUpdated, OccurredAt: t2, EventID: "e3",
	})
	if !ok || cur.State != pw.StatePastDue {
		t.Fatalf("active -> past_due failed: (%+v, %v)", cur, ok)
	}
	// Stale active from t1 MUST be rejected!
	if _, ok, _ := pw.ApplySubscriptionTransition(&cur, pw.SubscriptionTransition{
		TargetState: pw.StateActive, Kind: pw.KindSubscriptionUpdated, OccurredAt: t1, EventID: "e_stale",
	}); ok {
		t.Fatal("stale active at t1 must not override past_due at t2")
	}
	// Newer renewal at t3 recovers past_due -> active and extends period end.
	cur, ok, _ = pw.ApplySubscriptionTransition(&cur, pw.SubscriptionTransition{
		TargetState: pw.StateActive, Kind: pw.KindRenewal, OccurredAt: t3, EventID: "e4", CurrentPeriodEnd: &period2,
	})
	if !ok || cur.State != pw.StateActive || cur.CurrentPeriodEnd == nil || !cur.CurrentPeriodEnd.Equal(period2) {
		t.Fatalf("past_due -> active recovery failed: (%+v, %v)", cur, ok)
	}

	// 4. active -> paused -> resumed (active)
	cur, ok, _ = pw.ApplySubscriptionTransition(&cur, pw.SubscriptionTransition{
		TargetState: pw.StatePaused, Kind: pw.KindSubscriptionPaused, OccurredAt: t4, EventID: "e5",
	})
	if !ok || cur.State != pw.StatePaused {
		t.Fatalf("active -> paused failed: (%+v, %v)", cur, ok)
	}
	cur, ok, _ = pw.ApplySubscriptionTransition(&cur, pw.SubscriptionTransition{
		TargetState: pw.StateActive, Kind: pw.KindSubscriptionResumed, OccurredAt: t5, EventID: "e6",
	})
	if !ok || cur.State != pw.StateActive {
		t.Fatalf("paused -> active resume failed: (%+v, %v)", cur, ok)
	}

	// 5. Same-timestamp tie-break: canceled (60) beats active (40); stale active loses!
	canceledRec, ok, _ := pw.ApplySubscriptionTransition(&cur, pw.SubscriptionTransition{
		TargetState: pw.StateCanceled, Kind: pw.KindSubscriptionCanceled, OccurredAt: t5, EventID: "e7",
	})
	if !ok || canceledRec.State != pw.StateCanceled {
		t.Fatalf("same-timestamp canceled should beat active: (%+v, %v)", canceledRec, ok)
	}
	// Default policy: canceled is terminal against active/trialing/resumed.
	if _, ok, _ := pw.ApplySubscriptionTransition(&canceledRec, pw.SubscriptionTransition{
		TargetState: pw.StateActive, Kind: pw.KindSubscriptionUpdated, OccurredAt: t6, EventID: "e8",
	}); ok {
		t.Fatal("canceled must not regress to active")
	}
	// With AllowResumeFromCanceled policy, explicit strictly-newer resumed succeeds!
	resumedFromCanceled, ok, _ := pw.ApplySubscriptionTransition(&canceledRec, pw.SubscriptionTransition{
		TargetState: pw.StateActive, Kind: pw.KindSubscriptionResumed, OccurredAt: t6, EventID: "e8b",
	}, pw.StateMachinePolicy{AllowResumeFromCanceled: true})
	if !ok || resumedFromCanceled.State != pw.StateActive {
		t.Fatalf("AllowResumeFromCanceled failed: (%+v, %v)", resumedFromCanceled, ok)
	}

	// 6. Strictly terminal expired -> revoked upgrade allowed, but NEVER back to active even with AllowResumeFromCanceled!
	expRec, ok, _ := pw.ApplySubscriptionTransition(&resumedFromCanceled, pw.SubscriptionTransition{
		TargetState: pw.StateExpired, Kind: pw.KindSubscriptionExpired, OccurredAt: t6, EventID: "e9",
	})
	if !ok || expRec.State != pw.StateExpired {
		t.Fatalf("transition to expired failed: (%+v, %v)", expRec, ok)
	}
	if _, ok, _ := pw.ApplySubscriptionTransition(&expRec, pw.SubscriptionTransition{
		TargetState: pw.StateActive, Kind: pw.KindSubscriptionResumed, OccurredAt: t6.Add(time.Hour), EventID: "e10",
	}, pw.StateMachinePolicy{AllowResumeFromCanceled: true}); ok {
		t.Fatal("expired must be strictly terminal")
	}
	revRec, ok, _ := pw.ApplySubscriptionTransition(&expRec, pw.SubscriptionTransition{
		TargetState: pw.StateRevoked, Kind: pw.KindSubscriptionExpired, OccurredAt: t6, EventID: "e11",
	})
	if !ok || revRec.State != pw.StateRevoked {
		t.Fatalf("expired -> revoked upgrade failed: (%+v, %v)", revRec, ok)
	}
	if _, ok, _ := pw.ApplySubscriptionTransition(&revRec, pw.SubscriptionTransition{
		TargetState: pw.StateExpired, Kind: pw.KindSubscriptionExpired, OccurredAt: t6.Add(time.Hour), EventID: "e12",
	}); ok {
		t.Fatal("revoked must not downgrade to expired")
	}

	// 7. Legacy baseline override: restrictive revoked wins even with older timestamp!
	legacy := pw.SubscriptionRecord{
		State: pw.StateActive, ChangedAt: t5, Rank: pw.StateRank(pw.StateActive),
		Restriction: pw.RestrictionLevel(pw.StateActive), LegacyBaseline: true,
	}
	overridden, ok, _ := pw.ApplySubscriptionTransition(&legacy, pw.SubscriptionTransition{
		TargetState: pw.StateCanceled, Kind: pw.KindSubscriptionCanceled, OccurredAt: t1, EventID: "e_leg",
	})
	if !ok || overridden.State != pw.StateCanceled {
		t.Fatalf("legacy baseline restrictive override failed: (%+v, %v)", overridden, ok)
	}
}

// =============================================================================
// 3. Processor: Idempotency, Retry, Panic Safety, Refund Tombstones, Concurrency
// =============================================================================

func TestProcessorIdempotencyRetryCollisionAndPanicSafety(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	store := pw.NewMemoryStore()
	attempts := 0
	proc := pw.NewProcessor(pw.ProcessorConfig{
		Store: store,
		Handler: func(_ context.Context, ev *pw.NormalizedEvent, _ pw.ProcessInfo) error {
			attempts++
			if attempts == 1 {
				return errors.New("transient db blip")
			}
			if ev.EventID == "evt_panic" && attempts == 3 {
				panic("handler exploded")
			}
			return nil
		},
	})

	ev := &pw.NormalizedEvent{
		Provider:   pw.ProviderStripe,
		EventID:    "evt_retry_1",
		EventType:  "checkout.session.completed",
		Kind:       pw.KindPurchase,
		OrderID:    "cs_1",
		RawPayload: []byte(`{"id":"evt_retry_1","v":1}`),
		OccurredAt: time.Now().UTC(),
	}

	// 1st attempt fails transiently -> returns error and marks failed.
	if _, err := proc.ProcessEvent(ctx, ev); err == nil {
		t.Fatal("expected first attempt to fail")
	}
	// 2nd attempt retries cleanly -> processed!
	res2, err := proc.ProcessEvent(ctx, ev)
	if err != nil || res2.Outcome != pw.OutcomeProcessed || attempts != 2 {
		t.Fatalf("2nd attempt = (%+v, %v, attempts=%d)", res2, err, attempts)
	}
	// 3rd delivery with same payload (even reordered JSON keys) -> duplicate, handler NOT invoked!
	evReordered := *ev
	evReordered.RawPayload = []byte(`{"v":1, "id":"evt_retry_1"}`)
	res3, err := proc.ProcessEvent(ctx, &evReordered)
	if err != nil || res3.Outcome != pw.OutcomeDuplicate || attempts != 2 {
		t.Fatalf("3rd attempt = (%+v, %v, attempts=%d)", res3, err, attempts)
	}
	// Same EventID with conflicting payload -> ErrEventCollision!
	evCollision := *ev
	evCollision.RawPayload = []byte(`{"id":"evt_retry_1","v":999}`)
	if _, err := proc.ProcessEvent(ctx, &evCollision); !errors.Is(err, pw.ErrEventCollision) {
		t.Fatalf("expected ErrEventCollision, got %v", err)
	}

	// Panic releases event as failed so retry succeeds!
	evPanic := &pw.NormalizedEvent{
		Provider:   pw.ProviderStripe,
		EventID:    "evt_panic",
		EventType:  "checkout.session.completed",
		Kind:       pw.KindPurchase,
		OrderID:    "cs_panic",
		RawPayload: []byte(`{"id":"evt_panic"}`),
		OccurredAt: time.Now().UTC(),
	}
	func() {
		defer func() { _ = recover() }()
		_, _ = proc.ProcessEvent(ctx, evPanic)
	}()
	resAfterPanic, err := proc.ProcessEvent(ctx, evPanic)
	if err != nil || resAfterPanic.Outcome != pw.OutcomeProcessed {
		t.Fatalf("retry after panic = (%+v, %v)", resAfterPanic, err)
	}
}

func TestProcessorRefundTombstonesPreventResurrection(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	now := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)
	store := pw.NewMemoryStore(pw.WithMemoryClock(func() time.Time { return now }))

	var fulfilledOrders []string
	proc := pw.NewProcessor(pw.ProcessorConfig{
		Store: store,
		Now:   func() time.Time { return now },
		Handler: func(_ context.Context, ev *pw.NormalizedEvent, _ pw.ProcessInfo) error {
			if ev.Kind == pw.KindPurchase || ev.Kind == pw.KindSubscriptionCreated {
				fulfilledOrders = append(fulfilledOrders, ev.OrderID)
			}
			return nil
		},
	})

	// 1. Early Stripe charge.refunded arrives BEFORE checkout.session.completed!
	// Linked via shared PaymentRef "pi_cross_1".
	resRef, err := proc.ProcessEvent(ctx, &pw.NormalizedEvent{
		Provider:      pw.ProviderStripe,
		EventID:       "evt_early_refund",
		EventType:     "charge.refunded",
		Kind:          pw.KindRefund,
		OrderID:       "ch_early_1",
		PaymentRefs:   []string{"ch_early_1", "pi_cross_1"},
		AmountCents:   4900,
		RefundedCents: 4900,
		Currency:      "USD",
		OccurredAt:    now,
	})
	if err != nil || resRef.Outcome != pw.OutcomeProcessed || resRef.Tombstone == nil || !resRef.Tombstone.Full {
		t.Fatalf("early refund = (%+v, %v)", resRef, err)
	}

	// Late checkout.session.completed carrying "pi_cross_1" MUST be tombstoned (NOT fulfilled!).
	resLateBuy, err := proc.ProcessEvent(ctx, &pw.NormalizedEvent{
		Provider:    pw.ProviderStripe,
		EventID:     "evt_late_checkout",
		EventType:   "checkout.session.completed",
		Kind:        pw.KindPurchase,
		OrderID:     "cs_late_1",
		PaymentRefs: []string{"cs_late_1", "pi_cross_1"},
		AmountCents: 4900,
		Currency:    "USD",
		OccurredAt:  now.Add(-time.Minute),
	})
	if err != nil || resLateBuy.Outcome != pw.OutcomeTombstoned || len(fulfilledOrders) != 0 {
		t.Fatalf("late checkout should be tombstoned: res=%+v err=%v fulfilled=%v", resLateBuy, err, fulfilledOrders)
	}

	// 2. Partial refund does NOT tombstone order until cumulative partial refunds reach total!
	resPart1, err := proc.ProcessEvent(ctx, &pw.NormalizedEvent{
		Provider:      pw.ProviderPolar,
		EventID:       "evt_part_1",
		EventType:     "order.refunded",
		Kind:          pw.KindPartialRefund,
		OrderID:       "ord_part_1",
		AmountCents:   4000,
		RefundedCents: 1500,
		Currency:      "USD",
		OccurredAt:    now,
	})
	if err != nil || resPart1.Tombstone == nil || resPart1.Tombstone.Full || resPart1.Tombstone.RefundedCents != 1500 {
		t.Fatalf("partial refund 1 = (%+v, %v)", resPart1, err)
	}

	// Purchase still allowed after partial-only refund.
	resBuyPart, err := proc.ProcessEvent(ctx, &pw.NormalizedEvent{
		Provider:    pw.ProviderPolar,
		EventID:     "evt_buy_part",
		EventType:   "order.paid",
		Kind:        pw.KindPurchase,
		OrderID:     "ord_part_1",
		AmountCents: 4000,
		Currency:    "USD",
		OccurredAt:  now,
	})
	if err != nil || resBuyPart.Outcome != pw.OutcomeProcessed || len(fulfilledOrders) != 1 {
		t.Fatalf("purchase after partial refund = (%+v, %v, fulfilled=%v)", resBuyPart, err, fulfilledOrders)
	}

	// Second partial refund of 2500 brings cumulative to 4000 == total -> promotes to FULL tombstone!
	resPart2, err := proc.ProcessEvent(ctx, &pw.NormalizedEvent{
		Provider:      pw.ProviderPolar,
		EventID:       "evt_part_2",
		EventType:     "order.refunded",
		Kind:          pw.KindPartialRefund,
		OrderID:       "ord_part_1",
		AmountCents:   4000,
		RefundedCents: 2500,
		Currency:      "USD",
		OccurredAt:    now.Add(time.Minute),
	})
	if err != nil || resPart2.Tombstone == nil || !resPart2.Tombstone.Full || resPart2.Tombstone.RefundedCents != 4000 {
		t.Fatalf("partial refund 2 should promote to full: (%+v, %v)", resPart2, err)
	}

	// Subsequent purchase delivery for ord_part_1 is now blocked!
	resBlocked, err := proc.ProcessEvent(ctx, &pw.NormalizedEvent{
		Provider:   pw.ProviderPolar,
		EventID:    "evt_buy_part_late",
		EventType:  "order.paid",
		Kind:       pw.KindPurchase,
		OrderID:    "ord_part_1",
		OccurredAt: now,
	})
	if err != nil || resBlocked.Outcome != pw.OutcomeTombstoned {
		t.Fatalf("expected tombstoned after cumulative full refund, got (%+v, %v)", resBlocked, err)
	}
}

func TestProcessorConcurrentRaceAndInFlight(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	store := pw.NewMemoryStore()

	// 1. Concurrent duplicate delivery while first is in-flight returns ErrEventInProgress.
	entered := make(chan struct{})
	release := make(chan struct{})
	var handlerCalls atomic.Int64

	proc := pw.NewProcessor(pw.ProcessorConfig{
		Store: store,
		Handler: func(_ context.Context, ev *pw.NormalizedEvent, _ pw.ProcessInfo) error {
			handlerCalls.Add(1)
			if ev.EventID == "evt_inflight" {
				close(entered)
				<-release
			}
			return nil
		},
	})

	ev := &pw.NormalizedEvent{
		Provider:   pw.ProviderPolar,
		EventID:    "evt_inflight",
		EventType:  "order.paid",
		Kind:       pw.KindPurchase,
		OrderID:    "ord_inf",
		OccurredAt: time.Now().UTC(),
	}

	doneA := make(chan error, 1)
	go func() {
		_, err := proc.ProcessEvent(ctx, ev)
		doneA <- err
	}()
	<-entered

	resB, errB := proc.ProcessEvent(ctx, ev)
	if !errors.Is(errB, pw.ErrEventInProgress) || resB.Outcome != pw.OutcomeInProgress {
		t.Fatalf("concurrent duplicate = (%+v, %v), want ErrEventInProgress", resB, errB)
	}
	close(release)
	if err := <-doneA; err != nil {
		t.Fatalf("first delivery failed: %v", err)
	}

	// 2. High-concurrency storm of 40 goroutines sending overlapping subscription & duplicate events under -race.
	var wg sync.WaitGroup
	base := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)
	for i := range 40 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			evID := fmt.Sprintf("evt_storm_%d", idx%20) // 2x duplicates per event
			kind := pw.KindSubscriptionUpdated
			status := "active"
			if idx%20 == 19 {
				kind = pw.KindSubscriptionExpired
				status = "revoked"
			}
			_, _ = proc.ProcessEvent(ctx, &pw.NormalizedEvent{
				Provider:       pw.ProviderStripe,
				EventID:        evID,
				EventType:      "customer.subscription.updated",
				Kind:           kind,
				SubscriptionID: "sub_storm_1",
				Status:         status,
				OccurredAt:     base.Add(time.Duration(idx%20) * time.Second),
			})
		}(i)
	}
	wg.Wait()

	finalSub, err := store.GetSubscriptionState(ctx, pw.ProviderStripe, "sub_storm_1")
	if err != nil || finalSub == nil || finalSub.State != pw.StateRevoked {
		t.Fatalf("expected final monotonic state revoked after storm, got (%+v, %v)", finalSub, err)
	}
}

// =============================================================================
// 4. PostgreSQL Store Unit Tests (Mock pgx DB/Tx + Advisory Lock SQL Verification)
//    plus Optional Live PostgreSQL Test via TEST_DATABASE_URL
// =============================================================================

type fakePGXDB struct {
	mu            sync.Mutex
	lockMu        sync.Mutex
	advisoryLocks map[string]chan struct{}
	locksAcquired []string
	execs         []string
	events        map[string]pw.WebhookEventLog
	settlements   map[string]string
	tombstones    map[string]pw.RefundTombstone
	rawPartials   map[string][]byte // optional override to inject malformed JSONB
	subs          map[string]pw.SubscriptionRecord
	commitErr     error
}

func newFakePGXDB() *fakePGXDB {
	return &fakePGXDB{
		advisoryLocks: make(map[string]chan struct{}),
		events:        make(map[string]pw.WebhookEventLog),
		settlements:   make(map[string]string),
		tombstones:    make(map[string]pw.RefundTombstone),
		rawPartials:   make(map[string][]byte),
		subs:          make(map[string]pw.SubscriptionRecord),
	}
}

func (f *fakePGXDB) acquireAdvisoryLock(ctx context.Context, lockKey string) error {
	f.lockMu.Lock()
	ch, ok := f.advisoryLocks[lockKey]
	if !ok {
		ch = make(chan struct{}, 1)
		f.advisoryLocks[lockKey] = ch
	}
	f.lockMu.Unlock()

	select {
	case ch <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (f *fakePGXDB) releaseAdvisoryLock(lockKey string) {
	f.lockMu.Lock()
	ch := f.advisoryLocks[lockKey]
	f.lockMu.Unlock()
	if ch != nil {
		<-ch
	}
}

func (f *fakePGXDB) Begin(_ context.Context) (pgx.Tx, error) {
	return &fakePGXTx{db: f, heldLocks: make(map[string]struct{})}, nil
}

func (f *fakePGXDB) Exec(_ context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.execs = append(f.execs, strings.TrimSpace(sql))
	return pgconn.NewCommandTag("OK"), nil
}

func (f *fakePGXDB) Query(_ context.Context, sql string, args ...any) (pgx.Rows, error) {
	return f.queryLocked(sql, args...)
}

func (f *fakePGXDB) QueryRow(_ context.Context, sql string, args ...any) pgx.Row {
	return f.queryRowLocked(sql, args...)
}

type fakeRow struct {
	err    error
	values []any
}

func (r fakeRow) Scan(dest ...any) error {
	if r.err != nil {
		return r.err
	}
	if len(dest) != len(r.values) {
		return fmt.Errorf("scan count mismatch: dest=%d values=%d", len(dest), len(r.values))
	}
	for i := range dest {
		dv := reflect.ValueOf(dest[i])
		if dv.Kind() != reflect.Pointer {
			return fmt.Errorf("dest[%d] is not pointer", i)
		}
		if r.values[i] == nil {
			dv.Elem().Set(reflect.Zero(dv.Elem().Type()))
			continue
		}
		vv := reflect.ValueOf(r.values[i])
		if vv.Type().AssignableTo(dv.Elem().Type()) {
			dv.Elem().Set(vv)
		} else {
			return fmt.Errorf("dest[%d] cannot assign %s to %s", i, vv.Type(), dv.Elem().Type())
		}
	}
	return nil
}

type fakeRows struct {
	pgx.Rows
	rows []fakeRow
	idx  int
	err  error
}

func (r *fakeRows) Next() bool {
	if r.idx >= len(r.rows) {
		return false
	}
	r.idx++
	return true
}

func (r *fakeRows) Scan(dest ...any) error {
	return r.rows[r.idx-1].Scan(dest...)
}

func (r *fakeRows) Err() error { return r.err }
func (r *fakeRows) Close()     {}

func (f *fakePGXDB) queryLocked(sql string, args ...any) (pgx.Rows, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	if strings.Contains(sql, "FROM webhook_refund_tombstones") {
		prov := args[0].(string)
		candidates := args[1].([]string)
		var matched []pw.RefundTombstone
		for _, t := range f.tombstones {
			if string(t.Provider) != prov {
				continue
			}
			if overlaps(append([]string{t.OrderID}, t.Refs...), candidates) {
				matched = append(matched, t)
			}
		}
		sort.Slice(matched, func(i, j int) bool { return matched[i].OrderID < matched[j].OrderID })
		out := &fakeRows{}
		for _, t := range matched {
			key := string(t.Provider) + ":" + t.OrderID
			var pb []byte
			if raw, ok := f.rawPartials[key]; ok {
				pb = raw
			} else {
				pb, _ = json.Marshal(t.PartialEvents)
			}
			out.rows = append(out.rows, fakeRow{values: []any{
				string(t.Provider), t.OrderID, t.Refs, t.EventID, t.Full, t.RefundedCents,
				t.TotalCents, t.Currency, t.Reason, t.OccurredAt, t.RecordedAt, pb,
			}})
		}
		return out, nil
	}
	return &fakeRows{}, nil
}

func (f *fakePGXDB) queryRowLocked(sql string, args ...any) pgx.Row {
	f.mu.Lock()
	defer f.mu.Unlock()

	switch {
	case strings.Contains(sql, "SELECT 1 FROM webhook_event_logs") && strings.Contains(sql, "settlement_key"):
		key := args[0].(string) + ":" + args[1].(string)
		if _, ok := f.settlements[key]; !ok {
			return fakeRow{err: pgx.ErrNoRows}
		}
		return fakeRow{values: []any{1}}

	case strings.Contains(sql, "FROM webhook_event_logs"):
		key := args[0].(string) + ":" + args[1].(string)
		rec, ok := f.events[key]
		if !ok {
			return fakeRow{err: pgx.ErrNoRows}
		}
		return fakeRow{values: []any{
			rec.ID, string(rec.Provider), rec.EventID, rec.EventType, string(rec.Kind),
			rec.OrderID, rec.SubscriptionID, string(rec.Status), rec.PayloadHash,
			rec.Error, rec.Attempts, rec.CreatedAt, rec.UpdatedAt, rec.ProcessedAt,
			rec.LeaseToken, rec.LeaseExpiresAt,
		}}

	case strings.Contains(sql, "FROM webhook_refund_tombstones"):
		prov := args[0].(string)
		candidates := args[1].([]string)
		var matched []pw.RefundTombstone
		for _, t := range f.tombstones {
			if string(t.Provider) != prov {
				continue
			}
			if overlaps(append([]string{t.OrderID}, t.Refs...), candidates) {
				matched = append(matched, t)
			}
		}
		if len(matched) == 0 {
			return fakeRow{err: pgx.ErrNoRows}
		}
		sort.Slice(matched, func(i, j int) bool {
			if matched[i].Full != matched[j].Full {
				return matched[i].Full
			}
			return matched[i].RecordedAt.After(matched[j].RecordedAt)
		})
		t := matched[0]
		key := string(t.Provider) + ":" + t.OrderID
		var pb []byte
		if raw, ok := f.rawPartials[key]; ok {
			pb = raw
		} else {
			pb, _ = json.Marshal(t.PartialEvents)
		}
		return fakeRow{values: []any{
			string(t.Provider), t.OrderID, t.Refs, t.EventID, t.Full, t.RefundedCents,
			t.TotalCents, t.Currency, t.Reason, t.OccurredAt, t.RecordedAt, pb,
		}}

	case strings.Contains(sql, "FROM webhook_subscription_states"):
		key := args[0].(string) + ":" + args[1].(string)
		rec, ok := f.subs[key]
		if !ok {
			return fakeRow{err: pgx.ErrNoRows}
		}
		return fakeRow{values: []any{
			string(rec.Provider), rec.SubscriptionID, string(rec.State), rec.ChangedAt, rec.ModifiedAt,
			rec.EventID, rec.EventType, rec.Rank, rec.Restriction, rec.CurrentPeriodEnd, rec.EndsAt, rec.LegacyBaseline,
		}}
	}
	return fakeRow{err: pgx.ErrNoRows}
}

func overlaps(a, b []string) bool {
	set := make(map[string]struct{}, len(a))
	for _, s := range a {
		set[s] = struct{}{}
	}
	for _, s := range b {
		if _, ok := set[s]; ok {
			return true
		}
	}
	return false
}

type fakePGXTx struct {
	pgx.Tx
	db         *fakePGXDB
	committed  bool
	rolledBack bool
	heldLocks  map[string]struct{}
	lockOrder  []string
	ops        []func()
	pendingEvt map[string]pw.WebhookEventLog
}

func (tx *fakePGXTx) releaseAllLocks() {
	for i := len(tx.lockOrder) - 1; i >= 0; i-- {
		tx.db.releaseAdvisoryLock(tx.lockOrder[i])
	}
	tx.lockOrder = nil
	tx.heldLocks = nil
}

func (tx *fakePGXTx) Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	trimmed := strings.TrimSpace(sql)
	if trimmed == pw.AdvisoryLockSQL {
		lockKey := fmt.Sprintf("%v|%v", args[0], args[1])
		if _, already := tx.heldLocks[lockKey]; !already {
			if err := tx.db.acquireAdvisoryLock(ctx, lockKey); err != nil {
				return pgconn.CommandTag{}, err
			}
			tx.heldLocks[lockKey] = struct{}{}
			tx.lockOrder = append(tx.lockOrder, lockKey)
		}
		tx.db.mu.Lock()
		tx.db.execs = append(tx.db.execs, trimmed)
		tx.db.locksAcquired = append(tx.db.locksAcquired, lockKey)
		tx.db.mu.Unlock()
		return pgconn.NewCommandTag("SELECT 1"), nil
	}

	tx.db.mu.Lock()
	defer tx.db.mu.Unlock()
	tx.db.execs = append(tx.db.execs, trimmed)

	switch {
	case strings.Contains(trimmed, "INSERT INTO webhook_event_logs"):
		exp := args[11].(time.Time)
		rec := pw.WebhookEventLog{
			ID:             args[0].(string),
			Provider:       pw.Provider(args[1].(string)),
			EventID:        args[2].(string),
			EventType:      args[3].(string),
			Kind:           pw.EventKind(args[4].(string)),
			OrderID:        args[5].(string),
			SubscriptionID: args[6].(string),
			Status:         pw.EventStatus(args[7].(string)),
			PayloadHash:    args[8].(string),
			RawPayload:     args[9].([]byte),
			Attempts:       1,
			LeaseToken:     args[10].(string),
			LeaseExpiresAt: &exp,
			CreatedAt:      args[12].(time.Time),
			UpdatedAt:      args[12].(time.Time),
		}
		key := string(rec.Provider) + ":" + rec.EventID
		// Enforce ON CONFLICT (provider, event_id) DO NOTHING accurately!
		if _, exists := tx.db.events[key]; exists {
			return pgconn.NewCommandTag("INSERT 0 0"), nil
		}
		if tx.pendingEvt == nil {
			tx.pendingEvt = make(map[string]pw.WebhookEventLog)
		}
		tx.pendingEvt[key] = rec
		tx.ops = append(tx.ops, func() { tx.db.events[key] = rec })
		return pgconn.NewCommandTag("INSERT 0 1"), nil

	case strings.Contains(trimmed, "UPDATE webhook_event_logs") && strings.Contains(trimmed, "attempts = attempts + 1"):
		status := pw.EventStatus(args[0].(string))
		now := args[1].(time.Time)
		token := args[2].(string)
		exp := args[3].(time.Time)
		key := args[4].(string) + ":" + args[5].(string)
		wantStatus := pw.EventStatus(args[6].(string))
		rec, exists := tx.db.events[key]
		if !exists || rec.Status != wantStatus {
			return pgconn.NewCommandTag("UPDATE 0"), nil
		}
		if len(args) > 7 {
			if rec.LeaseToken != args[7].(string) {
				return pgconn.NewCommandTag("UPDATE 0"), nil
			}
		}
		rec.Status = status
		rec.Error = ""
		rec.Attempts++
		rec.UpdatedAt = now
		rec.LeaseToken = token
		rec.LeaseExpiresAt = &exp
		if tx.pendingEvt == nil {
			tx.pendingEvt = make(map[string]pw.WebhookEventLog)
		}
		tx.pendingEvt[key] = rec
		tx.ops = append(tx.ops, func() { tx.db.events[key] = rec })
		return pgconn.NewCommandTag("UPDATE 1"), nil

	case strings.Contains(trimmed, "UPDATE webhook_event_logs") && strings.Contains(trimmed, "processed_at"):
		status := pw.EventStatus(args[0].(string))
		now := args[1].(time.Time)
		settleKey := args[2].(string)
		key := args[3].(string) + ":" + args[4].(string)
		rec, exists := tx.db.events[key]
		if !exists {
			if pending, ok := tx.pendingEvt[key]; ok {
				rec = pending
				exists = true
			}
		}
		if !exists {
			return pgconn.NewCommandTag("UPDATE 0"), nil
		}
		if len(args) >= 7 {
			wantStatus := pw.EventStatus(args[5].(string))
			wantToken := args[6].(string)
			if rec.Status != wantStatus || rec.LeaseToken != wantToken {
				return pgconn.NewCommandTag("UPDATE 0"), nil
			}
		}
		rec.Status = status
		rec.Error = ""
		rec.UpdatedAt = now
		rec.LeaseToken = ""
		rec.LeaseExpiresAt = nil
		t := now
		rec.ProcessedAt = &t
		if tx.pendingEvt == nil {
			tx.pendingEvt = make(map[string]pw.WebhookEventLog)
		}
		tx.pendingEvt[key] = rec
		prov := args[3].(string)
		evID := args[4].(string)
		tx.ops = append(tx.ops, func() {
			tx.db.events[key] = rec
			if settleKey != "" {
				tx.db.settlements[prov+":"+settleKey] = evID
			}
		})
		return pgconn.NewCommandTag("UPDATE 1"), nil

	case strings.Contains(trimmed, "UPDATE webhook_event_logs") && strings.Contains(trimmed, "error = $2"):
		status := pw.EventStatus(args[0].(string))
		errMsg := args[1].(string)
		now := args[2].(time.Time)
		key := args[3].(string) + ":" + args[4].(string)
		rec, exists := tx.db.events[key]
		if !exists {
			return pgconn.NewCommandTag("UPDATE 0"), nil
		}
		if len(args) >= 7 {
			wantStatus := pw.EventStatus(args[5].(string))
			wantToken := args[6].(string)
			if rec.Status != wantStatus || rec.LeaseToken != wantToken {
				return pgconn.NewCommandTag("UPDATE 0"), nil
			}
		}
		rec.Status = status
		rec.Error = errMsg
		rec.UpdatedAt = now
		rec.LeaseToken = ""
		rec.LeaseExpiresAt = nil
		tx.ops = append(tx.ops, func() { tx.db.events[key] = rec })
		return pgconn.NewCommandTag("UPDATE 1"), nil

	case strings.Contains(trimmed, "UPDATE webhook_event_logs") && strings.Contains(trimmed, "SET settlement_key"):
		settleKey := args[0].(string)
		prov := args[1].(string)
		evID := args[2].(string)
		tx.ops = append(tx.ops, func() {
			tx.db.settlements[prov+":"+settleKey] = evID
		})
		return pgconn.NewCommandTag("UPDATE 1"), nil

	case strings.Contains(trimmed, "DELETE FROM webhook_refund_tombstones"):
		key := args[0].(string) + ":" + args[1].(string)
		tx.ops = append(tx.ops, func() { delete(tx.db.tombstones, key) })
		return pgconn.NewCommandTag("DELETE 1"), nil

	case strings.Contains(trimmed, "INSERT INTO webhook_refund_tombstones"):
		var partials []pw.PartialRefundRecord
		_ = json.Unmarshal([]byte(args[11].(string)), &partials)
		tomb := pw.RefundTombstone{
			Provider:      pw.Provider(args[0].(string)),
			OrderID:       args[1].(string),
			Refs:          args[2].([]string),
			EventID:       args[3].(string),
			Full:          args[4].(bool),
			RefundedCents: args[5].(int64),
			TotalCents:    args[6].(int64),
			Currency:      args[7].(string),
			Reason:        args[8].(string),
			OccurredAt:    args[9].(time.Time),
			RecordedAt:    args[10].(time.Time),
			PartialEvents: partials,
		}
		key := string(tomb.Provider) + ":" + tomb.OrderID
		tx.ops = append(tx.ops, func() { tx.db.tombstones[key] = tomb })
		return pgconn.NewCommandTag("INSERT 0 1"), nil

	case strings.Contains(trimmed, "INSERT INTO webhook_subscription_states"):
		rec := pw.SubscriptionRecord{
			Provider:         pw.Provider(args[0].(string)),
			SubscriptionID:   args[1].(string),
			State:            pw.SubscriptionState(args[2].(string)),
			ChangedAt:        args[3].(time.Time),
			ModifiedAt:       args[4].(*time.Time),
			EventID:          args[5].(string),
			EventType:        args[6].(string),
			Rank:             args[7].(int),
			Restriction:      args[8].(int),
			CurrentPeriodEnd: args[9].(*time.Time),
			EndsAt:           args[10].(*time.Time),
			LegacyBaseline:   args[11].(bool),
		}
		key := string(rec.Provider) + ":" + rec.SubscriptionID
		tx.ops = append(tx.ops, func() { tx.db.subs[key] = rec })
		return pgconn.NewCommandTag("INSERT 0 1"), nil
	}

	return pgconn.NewCommandTag("OK"), nil
}

func (tx *fakePGXTx) Query(_ context.Context, sql string, args ...any) (pgx.Rows, error) {
	return tx.db.queryLocked(sql, args...)
}

func (tx *fakePGXTx) QueryRow(_ context.Context, sql string, args ...any) pgx.Row {
	return tx.db.queryRowLocked(sql, args...)
}

func (tx *fakePGXTx) Commit(_ context.Context) error {
	defer tx.releaseAllLocks()
	tx.db.mu.Lock()
	defer tx.db.mu.Unlock()
	if tx.db.commitErr != nil {
		err := tx.db.commitErr
		tx.db.commitErr = nil
		tx.ops = nil
		return err
	}
	for _, op := range tx.ops {
		op()
	}
	tx.committed = true
	return nil
}

func (tx *fakePGXTx) Rollback(_ context.Context) error {
	defer tx.releaseAllLocks()
	tx.rolledBack = true
	tx.ops = nil
	return nil
}

func TestPostgresStoreSQLAndAdvisoryLocks(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	now := time.Date(2026, 12, 7, 15, 0, 0, 0, time.UTC)
	fakeDB := newFakePGXDB()
	store := pw.NewPostgresStore(fakeDB, pw.WithLockNamespace("myapp"), pw.WithPostgresClock(func() time.Time { return now }))

	// Schema DDL helper + identifier validation
	ddl := store.SchemaSQL()
	for _, want := range []string{
		"CREATE TABLE IF NOT EXISTS webhook_event_logs",
		"UNIQUE (provider, event_id)",
		"CREATE TABLE IF NOT EXISTS webhook_refund_tombstones",
		"USING GIN (refs)",
		"CREATE TABLE IF NOT EXISTS webhook_subscription_states",
	} {
		if !strings.Contains(ddl, want) {
			t.Fatalf("SchemaSQL missing %q:\n%s", want, ddl)
		}
	}
	if err := store.EnsureSchema(ctx); err != nil {
		t.Fatalf("EnsureSchema: %v", err)
	}

	// Table prefix & injection-safe identifier guard
	prefixed := pw.NewPostgresStore(fakeDB, pw.WithTablePrefix("billing_"), pw.WithTableNames("bad; DROP TABLE x;", "valid_tomb", "valid_subs"))
	prefDDL := prefixed.SchemaSQL()
	if !strings.Contains(prefDDL, "billing_webhook_event_logs") || strings.Contains(prefDDL, "DROP TABLE") || !strings.Contains(prefDDL, "valid_tomb") {
		t.Fatalf("unexpected prefixed/sanitized DDL:\n%s", prefDDL)
	}

	// End-to-end Processor running on PostgresStore!
	failOnce := true
	proc := pw.NewProcessor(pw.ProcessorConfig{
		Store: store,
		Now:   func() time.Time { return now },
		Handler: func(_ context.Context, ev *pw.NormalizedEvent, _ pw.ProcessInfo) error {
			if ev.EventID == "evt_pg_1" && failOnce {
				failOnce = false
				return errors.New("temporary downstream failure")
			}
			return nil
		},
	})

	ev := &pw.NormalizedEvent{
		Provider:       pw.ProviderStripe,
		EventID:        "evt_pg_1",
		EventType:      "customer.subscription.created",
		Kind:           pw.KindSubscriptionCreated,
		OrderID:        "sub_pg_1",
		SubscriptionID: "sub_pg_1",
		Status:         "active",
		OccurredAt:     now,
		RawPayload:     []byte(`{"id":"evt_pg_1"}`),
	}
	// 1st attempt fails -> MarkFailed -> 2nd attempt succeeds -> 3rd attempt duplicate!
	if _, err := proc.ProcessEvent(ctx, ev); err == nil {
		t.Fatal("expected first attempt failure")
	}
	res2, err := proc.ProcessEvent(ctx, ev)
	if err != nil || res2.Outcome != pw.OutcomeProcessed {
		t.Fatalf("retry on PostgresStore = (%+v, %v)", res2, err)
	}
	res3, err := proc.ProcessEvent(ctx, ev)
	if err != nil || res3.Outcome != pw.OutcomeDuplicate {
		t.Fatalf("duplicate on PostgresStore = (%+v, %v)", res3, err)
	}

	// Collision on PostgresStore
	evBad := *ev
	evBad.RawPayload = []byte(`{"id":"evt_pg_1","tampered":true}`)
	if _, err := proc.ProcessEvent(ctx, &evBad); !errors.Is(err, pw.ErrEventCollision) {
		t.Fatalf("expected ErrEventCollision, got %v", err)
	}

	// Refund tombstone + cross-ref lookup on PostgresStore
	if _, err := store.RecordRefundTombstone(ctx, pw.RefundTombstone{
		Provider:      pw.ProviderStripe,
		OrderID:       "ch_pg_1",
		Refs:          []string{"ch_pg_1", "pi_pg_1"},
		EventID:       "evt_pg_ref",
		Full:          true,
		RefundedCents: 2900,
		TotalCents:    2900,
		Currency:      "USD",
	}); err != nil {
		t.Fatalf("RecordRefundTombstone: %v", err)
	}
	refunded, tomb, err := store.IsRefunded(ctx, pw.ProviderStripe, "cs_pg_1", "pi_pg_1")
	if err != nil || !refunded || tomb == nil || tomb.OrderID != "ch_pg_1" {
		t.Fatalf("IsRefunded via ref = (%v, %+v, %v)", refunded, tomb, err)
	}

	// Verify scoped pg_advisory_xact_lock calls for event, subscription, and order!
	hasEventLock, hasSubLock, hasOrderLock := false, false, false
	for _, lk := range fakeDB.locksAcquired {
		if lk == "myapp:event|stripe:evt_pg_1" {
			hasEventLock = true
		}
		if lk == "myapp:subscription|stripe:sub_pg_1" {
			hasSubLock = true
		}
		if lk == "myapp:order|stripe:ch_pg_1" {
			hasOrderLock = true
		}
	}
	if !hasEventLock || !hasSubLock || !hasOrderLock {
		t.Fatalf("missing expected advisory locks; got %v", fakeDB.locksAcquired)
	}
}

func TestPostgresStoreLiveOptional(t *testing.T) {
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("TEST_DATABASE_URL not set; skipping live Postgres integration test")
	}
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatalf("pgxpool.New: %v", err)
	}
	defer pool.Close()

	prefix := fmt.Sprintf("pw_test_%d_", time.Now().UnixNano()%1000000)
	store := pw.NewPostgresStore(pool, pw.WithTablePrefix(prefix))
	if err := store.EnsureSchema(ctx); err != nil {
		t.Fatalf("EnsureSchema: %v", err)
	}
	defer func() {
		_, _ = pool.Exec(ctx, fmt.Sprintf("DROP TABLE IF EXISTS %swebhook_event_logs, %swebhook_refund_tombstones, %swebhook_subscription_states", prefix, prefix, prefix))
	}()

	proc := pw.NewProcessor(pw.ProcessorConfig{Store: store})
	res, err := proc.ProcessEvent(ctx, &pw.NormalizedEvent{
		Provider:   pw.ProviderPolar,
		EventID:    "live_evt_1",
		EventType:  "order.paid",
		Kind:       pw.KindPurchase,
		OrderID:    "live_ord_1",
		OccurredAt: time.Now().UTC(),
		RawPayload: []byte(`{"id":"live_evt_1"}`),
	})
	if err != nil || res.Outcome != pw.OutcomeProcessed {
		t.Fatalf("live ProcessEvent = (%+v, %v)", res, err)
	}
	dup, err := proc.ProcessEvent(ctx, &pw.NormalizedEvent{
		Provider:   pw.ProviderPolar,
		EventID:    "live_evt_1",
		EventType:  "order.paid",
		Kind:       pw.KindPurchase,
		OrderID:    "live_ord_1",
		OccurredAt: time.Now().UTC(),
		RawPayload: []byte(`{"id":"live_evt_1"}`),
	})
	if err != nil || dup.Outcome != pw.OutcomeDuplicate {
		t.Fatalf("live duplicate = (%+v, %v)", dup, err)
	}

	// Concurrent overlapping refund refs across two distinct OrderIDs sharing a ref.
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		_, _ = store.RecordRefundTombstone(ctx, pw.RefundTombstone{
			Provider: pw.ProviderStripe, OrderID: "live_a", Refs: []string{"live_a", "live_pi_shared"},
			EventID: "live_ref_a", RefundID: "re_live_a", RefundedCents: 1000, TotalCents: 5000, Currency: "USD",
		})
	}()
	go func() {
		defer wg.Done()
		_, _ = store.RecordRefundTombstone(ctx, pw.RefundTombstone{
			Provider: pw.ProviderStripe, OrderID: "live_b", Refs: []string{"live_b", "live_pi_shared"},
			EventID: "live_ref_b", RefundID: "re_live_b", RefundedCents: 1500, TotalCents: 5000, Currency: "USD",
		})
	}()
	wg.Wait()
	full, tomb, err := store.IsRefunded(ctx, pw.ProviderStripe, "live_pi_shared")
	if err != nil || full || tomb == nil || tomb.RefundedCents != 2500 || len(tomb.PartialEvents) != 2 {
		t.Fatalf("live concurrent refund merge = (full=%v, %+v, err=%v)", full, tomb, err)
	}

	// Cross-namespace ON CONFLICT DO NOTHING classification.
	storeOtherNS := pw.NewPostgresStore(pool, pw.WithTablePrefix(prefix), pw.WithLockNamespace("other_ns"))
	acqOther, err := storeOtherNS.Acquire(ctx, &pw.NormalizedEvent{
		Provider: pw.ProviderPolar, EventID: "live_evt_1", EventType: "order.paid",
		Kind: pw.KindPurchase, OrderID: "live_ord_1", OccurredAt: time.Now().UTC(),
		RawPayload: []byte(`{"id":"live_evt_1"}`),
	})
	if err != nil || acqOther.Acquired || !acqOther.Duplicate {
		t.Fatalf("live cross-namespace Acquire = (%+v, %v), want Duplicate", acqOther, err)
	}
}

// =============================================================================
// 5. Laravel for Go Package Registration & HTTP/Web Handler Tests
// =============================================================================

func TestLaravelPackageRegistrationAndHandlers(t *testing.T) {
	t.Parallel()

	var handled []string
	var mu sync.Mutex

	env := config.NewEnv(map[string]string{
		"APP_ENV":                      "testing",
		"APP_KEY":                      "base64:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
		"SESSION_DRIVER":               "memory",
		"CACHE_STORE":                  "memory",
		"PAYMENT_WEBHOOKS_PATH_PREFIX": "/webhooks/payments",
	})

	app, err := laravel.New(laravel.Options{
		Env:    env,
		Config: config.FromEnv(env),
		Packages: []laravel.Package{
			pw.New(func(cfg *pw.Config) {
				cfg.MountRoutes = true
				cfg.Verifiers = map[pw.Provider]pw.Verifier{
					pw.ProviderStripe: func(_ context.Context, h http.Header, _ []byte) error {
						if h.Get("X-Test-Sig") != "valid" {
							return errors.New("bad sig")
						}
						return nil
					},
				}
				cfg.Handler = func(ctx context.Context, ev *pw.NormalizedEvent, _ pw.ProcessInfo) error {
					if pw.From(ctx) == nil || pw.ProcessorFrom(ctx) == nil {
						return errors.New("missing paymentwebhooks services in ctx")
					}
					mu.Lock()
					handled = append(handled, string(ev.Provider)+":"+ev.EventID+":"+string(ev.Kind))
					mu.Unlock()
					return nil
				}
			}),
		},
		Routes: laravel.Routes{
			Bare: func(r *routing.Router, _ *config.Config) {
				r.Get("/check-pw", func(req *web.Request) *web.Response {
					return web.JSON(map[string]any{
						"hasPkg":  pw.From(req.Context()) != nil,
						"hasProc": pw.ProcessorFrom(req.Context()) != nil,
					})
				})
			},
		},
	})
	if err != nil {
		t.Fatalf("laravel.New: %v", err)
	}
	defer app.Close()

	// Check container registration.
	rec := httptest.NewRecorder()
	app.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "http://localhost/check-pw", nil))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"hasProc":true`) {
		t.Fatalf("check-pw = (%d, %s)", rec.Code, rec.Body.String())
	}

	// Stripe webhook without valid signature -> 401.
	stripeBody := []byte(`{"id":"evt_web_1","type":"checkout.session.completed","created":1796637600,"data":{"object":{"id":"cs_web_1","mode":"payment","amount_total":1900,"currency":"usd"}}}`)
	badReq := httptest.NewRequest(http.MethodPost, "http://localhost/webhooks/payments/stripe", bytes.NewReader(stripeBody))
	rec = httptest.NewRecorder()
	app.ServeHTTP(rec, badReq)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("unsigned stripe status = %d, want 401", rec.Code)
	}

	// Valid Stripe webhook -> 200 processed.
	okReq := httptest.NewRequest(http.MethodPost, "http://localhost/webhooks/payments/stripe", bytes.NewReader(stripeBody))
	okReq.Header.Set("X-Test-Sig", "valid")
	rec = httptest.NewRecorder()
	app.ServeHTTP(rec, okReq)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"outcome":"processed"`) {
		t.Fatalf("valid stripe status = (%d, %s)", rec.Code, rec.Body.String())
	}

	// Replay -> 200 duplicate without re-invoking handler.
	dupReq := httptest.NewRequest(http.MethodPost, "http://localhost/webhooks/payments/stripe", bytes.NewReader(stripeBody))
	dupReq.Header.Set("X-Test-Sig", "valid")
	rec = httptest.NewRecorder()
	app.ServeHTTP(rec, dupReq)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"outcome":"duplicate"`) {
		t.Fatalf("duplicate stripe status = (%d, %s)", rec.Code, rec.Body.String())
	}

	// Collision on same event ID -> 409 Conflict.
	colBody := []byte(`{"id":"evt_web_1","type":"checkout.session.completed","created":1796637600,"data":{"object":{"id":"cs_web_999","mode":"payment","amount_total":9999,"currency":"usd"}}}`)
	colReq := httptest.NewRequest(http.MethodPost, "http://localhost/webhooks/payments/stripe", bytes.NewReader(colBody))
	colReq.Header.Set("X-Test-Sig", "valid")
	rec = httptest.NewRecorder()
	app.ServeHTTP(rec, colReq)
	if rec.Code != http.StatusConflict {
		t.Fatalf("collision status = %d, want 409", rec.Code)
	}

	// Unknown provider -> 404.
	unkReq := httptest.NewRequest(http.MethodPost, "http://localhost/webhooks/payments/unknown", strings.NewReader(`{}`))
	rec = httptest.NewRecorder()
	app.ServeHTTP(rec, unkReq)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("unknown provider status = %d, want 404", rec.Code)
	}

	// Standalone net/http handler: 405 & 413 checks.
	standalone := pw.NewProcessor(pw.ProcessorConfig{MaxBodyBytes: 64}).HTTPHandler(pw.ProviderPolar)
	rec = httptest.NewRecorder()
	standalone.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/webhooks/polar", nil))
	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("GET status = %d, want 405", rec.Code)
	}
	rec = httptest.NewRecorder()
	standalone.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/webhooks/polar", bytes.NewReader(bytes.Repeat([]byte("x"), 100))))
	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized status = %d, want 413", rec.Code)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(handled) != 1 || handled[0] != "stripe:evt_web_1:purchase" {
		t.Fatalf("handled = %v, want [stripe:evt_web_1:purchase]", handled)
	}
}

func TestHelpersDisputeTombstonesWindowAndTxRollback(t *testing.T) {
	t.Parallel()

	// ParseProvider aliases & EventKind.IsSubscriptionKind
	for in, want := range map[string]pw.Provider{
		"polar":          pw.ProviderPolar,
		"STRIPE":         pw.ProviderStripe,
		"lemon-squeezy":  pw.ProviderLemonSqueezy,
		"paddle":         pw.ProviderPaddle,
		"paddle-classic": pw.ProviderPaddleClassic,
		"paddle_billing": pw.ProviderPaddleBilling,
	} {
		got, err := pw.ParseProvider(in)
		if err != nil || got != want {
			t.Fatalf("ParseProvider(%q) = (%q, %v), want %q", in, got, err, want)
		}
	}
	if _, err := pw.ParseProvider("bogus"); !errors.Is(err, pw.ErrUnsupportedProvider) {
		t.Fatalf("expected ErrUnsupportedProvider, got %v", err)
	}
	if !pw.KindSubscriptionPaused.IsSubscriptionKind() || pw.KindPurchase.IsSubscriptionKind() {
		t.Fatal("IsSubscriptionKind mismatch")
	}

	// Paddle Classic JSON body parsing
	evPC, err := pw.NormalizePaddleClassicBody("application/json", []byte(`{"alert_id":"42","alert_name":"subscription_cancelled","subscription_id":"900","email":"c@t.dev","event_time":"2026-12-01 00:00:00"}`))
	if err != nil || evPC.Kind != pw.KindSubscriptionCanceled || evPC.SubscriptionID != "900" {
		t.Fatalf("NormalizePaddleClassicBody JSON = (%+v, %v)", evPC, err)
	}

	// Dispute tombstones + TombstoneWindow age cutoff
	now := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)
	store := pw.NewMemoryStore(pw.WithMemoryClock(func() time.Time { return now }))
	proc := pw.NewProcessor(pw.ProcessorConfig{
		Store:                   store,
		RecordDisputeTombstones: true,
		TombstoneWindow:         24 * time.Hour,
		Now:                     func() time.Time { return now },
	})
	ctx := context.Background()

	// Ancient refund older than 24h window should NOT record tombstone.
	_, err = proc.ProcessEvent(ctx, &pw.NormalizedEvent{
		Provider: pw.ProviderPolar, EventID: "evt_old_ref", EventType: "order.refunded",
		Kind: pw.KindRefund, OrderID: "ord_ancient", OccurredAt: now.Add(-48 * time.Hour),
	})
	if err != nil {
		t.Fatalf("ancient refund: %v", err)
	}
	if refunded, _, _ := store.IsRefunded(ctx, pw.ProviderPolar, "ord_ancient"); refunded {
		t.Fatal("ancient refund outside TombstoneWindow should not record tombstone")
	}

	// Dispute records full tombstone when RecordDisputeTombstones=true.
	_, err = proc.ProcessEvent(ctx, &pw.NormalizedEvent{
		Provider: pw.ProviderStripe, EventID: "evt_disp_1", EventType: "charge.dispute.created",
		Kind: pw.KindDispute, OrderID: "ch_disp_1", PaymentRefs: []string{"ch_disp_1", "pi_disp_1"},
		AmountCents: 2900, Currency: "USD", OccurredAt: now,
	})
	if err != nil {
		t.Fatalf("dispute: %v", err)
	}
	if refunded, _, _ := store.IsRefunded(ctx, pw.ProviderStripe, "cs_x", "pi_disp_1"); !refunded {
		t.Fatal("dispute tombstone should mark pi_disp_1 refunded")
	}

	// CompareCursors ordering check
	c1 := pw.SubscriptionRecord{State: pw.StateActive, ChangedAt: now, Rank: pw.StateRank(pw.StateActive), EventID: "a"}
	c2 := pw.SubscriptionRecord{State: pw.StateCanceled, ChangedAt: now, Rank: pw.StateRank(pw.StateCanceled), EventID: "b"}
	if pw.CompareCursors(c2, c1) <= 0 || pw.CompareCursors(c1, c2) >= 0 {
		t.Fatal("CompareCursors rank tie-break failed")
	}

	// WithScopedTx rollback on callback error
	fakeDB := newFakePGXDB()
	pgStore := pw.NewPostgresStore(fakeDB)
	errBoom := errors.New("boom")
	if err := pgStore.WithScopedTx(ctx, []pw.LockScope{{Namespace: "custom", Key: "k1"}}, func(_ pgx.Tx) error {
		return errBoom
	}); !errors.Is(err, errBoom) {
		t.Fatalf("WithScopedTx err = %v, want boom", err)
	}

	// Explicit MountProviders + Disabled 404
	env := config.NewEnv(map[string]string{
		"APP_ENV":                  "testing",
		"APP_KEY":                  "base64:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
		"SESSION_DRIVER":           "memory",
		"CACHE_STORE":              "memory",
		"PAYMENT_WEBHOOKS_ENABLED": "false",
	})
	app, err := laravel.New(laravel.Options{
		Env:    env,
		Config: config.FromEnv(env),
		Packages: []laravel.Package{
			pw.New(func(cfg *pw.Config) {
				cfg.MountProviders = []pw.Provider{pw.ProviderPolar}
			}),
		},
	})
	if err != nil {
		t.Fatalf("laravel.New disabled: %v", err)
	}
	defer app.Close()
	rec := httptest.NewRecorder()
	app.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "http://localhost/webhooks/payments/polar", strings.NewReader(`{}`)))
	if rec.Code != http.StatusNotFound {
		t.Fatalf("disabled package status = %d, want 404", rec.Code)
	}
}
