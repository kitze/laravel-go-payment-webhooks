package paymentwebhooks

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// Normalize converts a raw webhook payload from Polar, Stripe, LemonSqueezy,
// Paddle Classic, or Paddle Billing into a unified canonical NormalizedEvent.
func Normalize(provider Provider, headers http.Header, body []byte) (*NormalizedEvent, error) {
	switch provider {
	case ProviderPolar:
		return NormalizePolar(headers, body)
	case ProviderStripe:
		return NormalizeStripe(headers, body)
	case ProviderLemonSqueezy:
		return NormalizeLemonSqueezy(headers, body)
	case ProviderPaddle:
		return NormalizePaddle(headers, body)
	case ProviderPaddleClassic:
		return NormalizePaddleClassicBody(headerContentType(headers), body)
	case ProviderPaddleBilling:
		return NormalizePaddleBilling(headers, body)
	default:
		return nil, fmt.Errorf("%w: %q", ErrUnsupportedProvider, provider)
	}
}

// =============================================================================
// Polar Normalizer
// =============================================================================

// NormalizePolar converts a Polar webhook JSON payload into a NormalizedEvent.
func NormalizePolar(headers http.Header, body []byte) (*NormalizedEvent, error) {
	parsed, err := decodeJSONMap(body)
	if err != nil || parsed == nil {
		return nil, fmt.Errorf("%w: polar payload is not valid JSON", ErrInvalidPayload)
	}
	eventType := readStr(parsed, "type")
	if eventType == "" {
		return nil, fmt.Errorf("%w: polar payload missing type", ErrInvalidPayload)
	}
	data := asMap(parsed["data"])
	if data == nil {
		return nil, fmt.Errorf("%w: polar payload missing data", ErrInvalidPayload)
	}

	eventID := ""
	if headers != nil {
		eventID = strings.TrimSpace(headers.Get("webhook-id"))
	}
	if eventID == "" {
		eventID = readStr(parsed, "id")
	}
	if eventID == "" {
		eventID = fmt.Sprintf("%s:%s:%s", eventType, readStr(data, "id"), readStr(parsed, "timestamp"))
	}

	envTS := parseAnyTime(parsed["timestamp"])

	switch eventType {
	case "order.paid", "order.refunded", "order.updated":
		customer := asMap(data["customer"])
		if customer == nil {
			customer = asMap(data["user"])
		}
		product := asMap(data["product"])
		orderID := readStr(data, "id")
		subID := readStr(data, "subscription_id")
		billingReason := readStr(data, "billing_reason")
		orderStatus := strings.ToLower(readStr(data, "status"))

		kind := KindIgnored
		switch eventType {
		case "order.paid":
			if subID != "" && (billingReason == "subscription_cycle" || billingReason == "subscription_update") {
				kind = KindRenewal
			} else {
				kind = KindPurchase
			}
		case "order.refunded":
			kind = KindRefund
		case "order.updated":
			switch orderStatus {
			case "refunded":
				kind = KindRefund
			case "partially_refunded":
				kind = KindPartialRefund
			}
		}

		totalAmt, ok, err := readInt64Strict(data, "total_amount")
		if err != nil {
			return nil, fmt.Errorf("%w: invalid polar total_amount: %v", ErrInvalidPayload, err)
		}
		if !ok {
			totalAmt, _, err = readInt64Strict(data, "amount")
			if err != nil {
				return nil, fmt.Errorf("%w: invalid polar amount: %v", ErrInvalidPayload, err)
			}
		}
		refundedAmt, hasRefunded, err := readInt64Strict(data, "refunded_amount")
		if err != nil {
			return nil, fmt.Errorf("%w: invalid polar refunded_amount: %v", ErrInvalidPayload, err)
		}
		refundCumulative := false
		if kind == KindRefund || kind == KindPartialRefund {
			if hasRefunded {
				refundCumulative = true
			}
			if kind == KindRefund {
				if orderStatus == "partially_refunded" || (hasRefunded && totalAmt > 0 && refundedAmt > 0 && refundedAmt < totalAmt) {
					kind = KindPartialRefund
				}
				if !hasRefunded {
					refundedAmt = totalAmt
				}
			}
		}

		email := firstNonEmpty(readStr(data, "customer_email"), readStr(customer, "email"))
		customerID := firstNonEmpty(readStr(data, "customer_id"), readStr(customer, "id"))
		productID := resolvePolarProductID(data)
		currency := normCurrency(readStr(data, "currency"))
		var occurredAt time.Time
		if eventType == "order.refunded" || eventType == "order.updated" {
			occurredAt = firstNonZeroTime(
				envTS,
				parseAnyTime(data["refunded_at"]),
				parseAnyTime(data["modified_at"]),
				parseAnyTime(data["created_at"]),
				time.Now().UTC(),
			)
		} else {
			occurredAt = firstNonZeroTime(envTS, parseAnyTime(data["created_at"]), time.Now().UTC())
		}
		modifiedAt := parseAnyTime(data["modified_at"])

		var periodEnd *time.Time
		if subObj := asMap(data["subscription"]); subObj != nil {
			periodEnd = parseAnyTime(subObj["current_period_end"])
		}

		meta := cloneMetadata(asMap(data["metadata"]))
		setMetaIfNonEmpty(meta, "organization_id", readStr(data, "organization_id"))
		setMetaIfNonEmpty(meta, "checkout_id", readStr(data, "checkout_id"))
		setMetaIfNonEmpty(meta, "billing_reason", billingReason)
		setMetaIfNonEmpty(meta, "order_status", orderStatus)
		if product != nil {
			setMetaIfNonEmpty(meta, "product_name", readStr(product, "name"))
		}
		if customer != nil {
			setMetaIfNonEmpty(meta, "external_customer_id", readStr(customer, "external_id"))
		}

		return &NormalizedEvent{
			Provider:               ProviderPolar,
			EventID:                eventID,
			EventType:              eventType,
			Kind:                   kind,
			OrderID:                orderID,
			SubscriptionID:         subID,
			CustomerID:             customerID,
			CustomerEmail:          email,
			ProductID:              productID,
			AmountCents:            totalAmt,
			RefundedCents:          refundedAmt,
			RefundAmountCumulative: refundCumulative,
			Currency:               currency,
			Status:                 orderStatus,
			IsRecurring:            subID != "",
			CurrentPeriodEnd:       periodEnd,
			OccurredAt:             occurredAt,
			ModifiedAt:             modifiedAt,
			PaymentRefs:            uniqueNonEmpty(orderID, readStr(data, "checkout_id")),
			Metadata:               meta,
			RawPayload:             cloneBytes(body),
		}, nil

	case "subscription.created",
		"subscription.active",
		"subscription.updated",
		"subscription.past_due",
		"subscription.canceled",
		"subscription.uncanceled",
		"subscription.revoked":
		customer := asMap(data["customer"])
		if customer == nil {
			customer = asMap(data["user"])
		}
		subID := readStr(data, "id")
		status := strings.ToLower(readStr(data, "status"))
		cancelAtPeriodEnd := readBool(data, "cancel_at_period_end")
		periodEnd := parseAnyTime(data["current_period_end"])
		endsAt := firstTimePtr(parseAnyTime(data["ends_at"]), periodEnd)

		var kind EventKind
		switch eventType {
		case "subscription.created":
			kind = KindSubscriptionCreated
		case "subscription.active":
			kind = KindSubscriptionUpdated
			if status == "" {
				status = "active"
			}
		case "subscription.past_due":
			kind = KindSubscriptionUpdated
			if status == "" {
				status = "past_due"
			}
		case "subscription.uncanceled":
			kind = KindSubscriptionResumed
			if status == "" {
				status = "active"
			}
		case "subscription.canceled":
			if cancelAtPeriodEnd && status != "revoked" {
				kind = KindSubscriptionCancelScheduled
			} else {
				kind = KindSubscriptionCanceled
				if status == "" {
					status = "canceled"
				}
			}
		case "subscription.revoked":
			kind = KindSubscriptionExpired
			status = "revoked"
		case "subscription.updated":
			switch {
			case status == "revoked":
				kind = KindSubscriptionExpired
			case status == "canceled" && !cancelAtPeriodEnd:
				kind = KindSubscriptionCanceled
			case cancelAtPeriodEnd:
				kind = KindSubscriptionCancelScheduled
			default:
				kind = KindSubscriptionUpdated
			}
		}

		amt, _ := readInt64(data, "amount")
		email := firstNonEmpty(readStr(data, "customer_email"), readStr(customer, "email"))
		customerID := firstNonEmpty(readStr(data, "customer_id"), readStr(customer, "id"))
		createdAt := firstNonZeroTime(envTS, parseAnyTime(data["modified_at"]), parseAnyTime(data["created_at"]), time.Now().UTC())
		modifiedAt := parseAnyTime(data["modified_at"])

		meta := cloneMetadata(asMap(data["metadata"]))
		setMetaIfNonEmpty(meta, "checkout_id", readStr(data, "checkout_id"))
		if customer != nil {
			setMetaIfNonEmpty(meta, "external_customer_id", readStr(customer, "external_id"))
		}

		return &NormalizedEvent{
			Provider:          ProviderPolar,
			EventID:           eventID,
			EventType:         eventType,
			Kind:              kind,
			OrderID:           subID,
			SubscriptionID:    subID,
			CustomerID:        customerID,
			CustomerEmail:     email,
			ProductID:         resolvePolarProductID(data),
			AmountCents:       amt,
			Currency:          normCurrency(readStr(data, "currency")),
			Status:            status,
			IsRecurring:       true,
			CancelAtPeriodEnd: cancelAtPeriodEnd,
			CurrentPeriodEnd:  periodEnd,
			EndsAt:            endsAt,
			OccurredAt:        createdAt,
			ModifiedAt:        modifiedAt,
			Metadata:          meta,
			RawPayload:        cloneBytes(body),
		}, nil

	default:
		return &NormalizedEvent{
			Provider:   ProviderPolar,
			EventID:    eventID,
			EventType:  eventType,
			Kind:       KindIgnored,
			OccurredAt: firstNonZeroTime(envTS, time.Now().UTC()),
			RawPayload: cloneBytes(body),
		}, nil
	}
}

func resolvePolarProductID(data map[string]any) string {
	if pid := readStr(data, "product_id"); pid != "" {
		return pid
	}
	if prod := asMap(data["product"]); prod != nil {
		if pid := readStr(prod, "id"); pid != "" {
			return pid
		}
	}
	if items, ok := data["items"].([]any); ok && len(items) > 0 {
		if first := asMap(items[0]); first != nil {
			if pid := readStr(first, "product_id"); pid != "" {
				return pid
			}
			if prod := asMap(first["product"]); prod != nil {
				return readStr(prod, "id")
			}
		}
	}
	return ""
}

// =============================================================================
// Stripe Normalizer
// =============================================================================

// NormalizeStripe converts a Stripe Event JSON payload into a NormalizedEvent.
func NormalizeStripe(_ http.Header, body []byte) (*NormalizedEvent, error) {
	parsed, err := decodeJSONMap(body)
	if err != nil || parsed == nil {
		return nil, fmt.Errorf("%w: invalid stripe webhook payload", ErrInvalidPayload)
	}
	eventType := readStr(parsed, "type")
	dataWrap := asMap(parsed["data"])
	obj := asMap(nil)
	if dataWrap != nil {
		obj = asMap(dataWrap["object"])
	}
	if eventType == "" || obj == nil {
		return nil, fmt.Errorf("%w: invalid stripe webhook payload", ErrInvalidPayload)
	}

	eventID := readStr(parsed, "id")
	if eventID == "" {
		eventID = fmt.Sprintf("%s:%s", eventType, readStr(obj, "id"))
	}
	occurredAt := time.Now().UTC()
	if c, ok := readInt64(parsed, "created"); ok && c > 0 {
		occurredAt = time.Unix(c, 0).UTC()
	} else if c, ok := readInt64(obj, "created"); ok && c > 0 {
		occurredAt = time.Unix(c, 0).UTC()
	}

	switch eventType {
	case "checkout.session.completed", "checkout.session.async_payment_succeeded":
		mode := strings.ToLower(readStr(obj, "mode"))
		paymentStatus := strings.ToLower(readStr(obj, "payment_status"))
		isSub := mode == "subscription"
		sessID := readStr(obj, "id")
		subID := idOf(obj["subscription"])
		pi := idOf(obj["payment_intent"])
		invID := idOf(obj["invoice"])
		orderID := sessID
		kind := KindIgnored
		settlementKey := ""

		// Setup sessions never represent payment settlement. For checkout.session.completed,
		// delayed payment methods arrive with payment_status="unpaid" and settle later via
		// checkout.session.async_payment_succeeded.
		settled := false
		if mode != "setup" {
			if eventType == "checkout.session.async_payment_succeeded" {
				settled = true
			} else if paymentStatus == "" || paymentStatus == "paid" || paymentStatus == "no_payment_required" {
				settled = true
			}
		}
		if settled {
			if isSub {
				kind = KindSubscriptionCreated
				if subID != "" {
					orderID = subID
				}
			} else {
				kind = KindPurchase
			}
			if sessID != "" {
				settlementKey = "checkout:" + sessID
			}
		}

		email := firstNonEmpty(readStr(obj, "customer_email"), readStr(asMap(obj["customer_details"]), "email"))
		amt, _, err := readInt64Strict(obj, "amount_total")
		if err != nil {
			return nil, fmt.Errorf("%w: invalid stripe amount_total: %v", ErrInvalidPayload, err)
		}
		meta := cloneMetadata(asMap(obj["metadata"]))
		setMetaIfNonEmpty(meta, "mode", mode)
		setMetaIfNonEmpty(meta, "payment_status", paymentStatus)
		setMetaIfNonEmpty(meta, "client_reference_id", readStr(obj, "client_reference_id"))
		setMetaIfNonEmpty(meta, "payment_intent", pi)
		setMetaIfNonEmpty(meta, "session_id", sessID)

		return &NormalizedEvent{
			Provider:       ProviderStripe,
			EventID:        eventID,
			EventType:      eventType,
			Kind:           kind,
			OrderID:        orderID,
			SubscriptionID: subID,
			CustomerID:     idOf(obj["customer"]),
			CustomerEmail:  email,
			ProductID:      extractStripeProductID(obj),
			AmountCents:    amt,
			SettlementKey:  settlementKey,
			Currency:       normCurrency(readStr(obj, "currency")),
			Status:         paymentStatus,
			IsRecurring:    isSub,
			OccurredAt:     occurredAt,
			PaymentRefs:    uniqueNonEmpty(sessID, invID, pi),
			Metadata:       meta,
			RawPayload:     cloneBytes(body),
		}, nil

	case "invoice.paid", "invoice.payment_succeeded":
		invID := readStr(obj, "id")
		subID := extractStripeInvoiceSubID(obj)
		billingReason := readStr(obj, "billing_reason")
		kind := KindPurchase
		orderID := invID
		if subID != "" {
			if billingReason == "subscription_create" {
				kind = KindSubscriptionCreated
				orderID = subID
			} else {
				kind = KindRenewal
			}
		}
		productID, periodEnd := extractStripeInvoiceLineInfo(obj)
		amt, _, err := readInt64Strict(obj, "amount_paid")
		if err != nil {
			return nil, fmt.Errorf("%w: invalid stripe amount_paid: %v", ErrInvalidPayload, err)
		}
		pi := idOf(obj["payment_intent"])
		ch := idOf(obj["charge"])

		meta := cloneMetadata(asMap(obj["metadata"]))
		setMetaIfNonEmpty(meta, "billing_reason", billingReason)
		setMetaIfNonEmpty(meta, "invoice_number", readStr(obj, "number"))
		setMetaIfNonEmpty(meta, "hosted_invoice_url", readStr(obj, "hosted_invoice_url"))

		return &NormalizedEvent{
			Provider:         ProviderStripe,
			EventID:          eventID,
			EventType:        eventType,
			Kind:             kind,
			OrderID:          orderID,
			SubscriptionID:   subID,
			CustomerID:       idOf(obj["customer"]),
			CustomerEmail:    readStr(obj, "customer_email"),
			ProductID:        productID,
			AmountCents:      amt,
			Currency:         normCurrency(readStr(obj, "currency")),
			Status:           firstNonEmpty(readStr(obj, "status"), "paid"),
			IsRecurring:      subID != "",
			CurrentPeriodEnd: periodEnd,
			OccurredAt:       occurredAt,
			PaymentRefs:      uniqueNonEmpty(invID, pi, ch),
			Metadata:         meta,
			RawPayload:       cloneBytes(body),
		}, nil

	case "invoice.payment_failed":
		invID := readStr(obj, "id")
		subID := extractStripeInvoiceSubID(obj)
		amt, _, err := readInt64Strict(obj, "amount_due")
		if err != nil {
			return nil, fmt.Errorf("%w: invalid stripe amount_due: %v", ErrInvalidPayload, err)
		}
		return &NormalizedEvent{
			Provider:       ProviderStripe,
			EventID:        eventID,
			EventType:      eventType,
			Kind:           KindPaymentFailed,
			OrderID:        invID,
			SubscriptionID: subID,
			CustomerID:     idOf(obj["customer"]),
			CustomerEmail:  readStr(obj, "customer_email"),
			AmountCents:    amt,
			Currency:       normCurrency(readStr(obj, "currency")),
			Status:         "payment_failed",
			IsRecurring:    subID != "",
			OccurredAt:     occurredAt,
			PaymentRefs:    uniqueNonEmpty(invID, idOf(obj["payment_intent"]), idOf(obj["charge"])),
			Metadata:       cloneMetadata(asMap(obj["metadata"])),
			RawPayload:     cloneBytes(body),
		}, nil

	case "customer.subscription.created",
		"customer.subscription.updated",
		"customer.subscription.deleted",
		"customer.subscription.paused",
		"customer.subscription.resumed":
		subID := readStr(obj, "id")
		status := strings.ToLower(readStr(obj, "status"))
		cancelAt, hasCancelAt := readInt64(obj, "cancel_at")
		cancelAtPeriodEnd := readBool(obj, "cancel_at_period_end") || (hasCancelAt && cancelAt > 0)
		periodEnd := extractStripeSubscriptionPeriodEnd(obj)
		var endsAt *time.Time
		if hasCancelAt && cancelAt > 0 {
			t := time.Unix(cancelAt, 0).UTC()
			endsAt = &t
		} else if cancelAtPeriodEnd {
			endsAt = cloneTimePtr(periodEnd)
		}

		var kind EventKind
		switch eventType {
		case "customer.subscription.created":
			kind = KindSubscriptionCreated
		case "customer.subscription.deleted":
			kind = KindSubscriptionExpired
			if status == "" {
				status = "canceled"
			}
		case "customer.subscription.paused":
			kind = KindSubscriptionPaused
			if status == "" {
				status = "paused"
			}
		case "customer.subscription.resumed":
			kind = KindSubscriptionResumed
			if status == "" {
				status = "active"
			}
		case "customer.subscription.updated":
			switch {
			case status == "canceled":
				kind = KindSubscriptionCanceled
			case status == "paused":
				kind = KindSubscriptionPaused
			case cancelAtPeriodEnd:
				kind = KindSubscriptionCancelScheduled
			default:
				kind = KindSubscriptionUpdated
			}
		}

		productID, unitAmt := extractStripeSubscriptionItem(obj)
		custObj := asMap(obj["customer"])
		objMeta := asMap(obj["metadata"])
		email := firstNonEmpty(readStr(custObj, "email"), readStr(objMeta, "customer_email"))

		meta := cloneMetadata(objMeta)
		meta["cancel_at_period_end"] = cancelAtPeriodEnd
		if periodEnd != nil {
			meta["current_period_end"] = periodEnd.Format(time.RFC3339)
		}
		if pc := asMap(obj["pause_collection"]); pc != nil {
			meta["pause_collection"] = true
			setMetaIfNonEmpty(meta, "pause_collection_behavior", readStr(pc, "behavior"))
		}

		return &NormalizedEvent{
			Provider:          ProviderStripe,
			EventID:           eventID,
			EventType:         eventType,
			Kind:              kind,
			OrderID:           subID,
			SubscriptionID:    subID,
			CustomerID:        idOf(obj["customer"]),
			CustomerEmail:     email,
			ProductID:         productID,
			AmountCents:       unitAmt,
			Currency:          normCurrency(readStr(obj, "currency")),
			Status:            status,
			IsRecurring:       true,
			CancelAtPeriodEnd: cancelAtPeriodEnd,
			CurrentPeriodEnd:  periodEnd,
			EndsAt:            endsAt,
			OccurredAt:        occurredAt,
			Metadata:          meta,
			RawPayload:        cloneBytes(body),
		}, nil

	case "charge.refunded":
		chargeID := readStr(obj, "id")
		pi := idOf(obj["payment_intent"])
		invID := idOf(obj["invoice"])
		totalAmt, _, err := readInt64Strict(obj, "amount")
		if err != nil {
			return nil, fmt.Errorf("%w: invalid stripe charge amount: %v", ErrInvalidPayload, err)
		}
		refundedAmt, hasRefunded, err := readInt64Strict(obj, "amount_refunded")
		if err != nil {
			return nil, fmt.Errorf("%w: invalid stripe charge amount_refunded: %v", ErrInvalidPayload, err)
		}

		kind := KindRefund
		if flag, ok := obj["refunded"].(bool); ok && !flag {
			kind = KindPartialRefund
		} else if totalAmt > 0 && refundedAmt > 0 && refundedAmt < totalAmt {
			kind = KindPartialRefund
		}
		if !hasRefunded || (kind == KindRefund && refundedAmt == 0) {
			refundedAmt = totalAmt
		}

		email := firstNonEmpty(readStr(asMap(obj["billing_details"]), "email"), readStr(obj, "receipt_email"))
		meta := cloneMetadata(asMap(obj["metadata"]))
		setMetaIfNonEmpty(meta, "payment_intent", pi)
		if refs := asMap(obj["refunds"]); refs != nil {
			if arr, ok := refs["data"].([]any); ok && len(arr) > 0 {
				if first := asMap(arr[0]); first != nil {
					setMetaIfNonEmpty(meta, "refund_reason", readStr(first, "reason"))
				}
			}
		}

		return &NormalizedEvent{
			Provider:               ProviderStripe,
			EventID:                eventID,
			EventType:              eventType,
			Kind:                   kind,
			OrderID:                chargeID,
			CustomerID:             idOf(obj["customer"]),
			CustomerEmail:          email,
			AmountCents:            totalAmt,
			RefundedCents:          refundedAmt,
			RefundAmountCumulative: true, // Stripe charge.amount_refunded is always a cumulative total.
			Currency:               normCurrency(readStr(obj, "currency")),
			Status:                 "refunded",
			OccurredAt:             occurredAt,
			PaymentRefs:            uniqueNonEmpty(chargeID, pi, invID),
			Metadata:               meta,
			RawPayload:             cloneBytes(body),
		}, nil

	case "charge.dispute.created", "charge.dispute.updated", "charge.dispute.closed":
		dispID := readStr(obj, "id")
		chargeID := idOf(obj["charge"])
		pi := idOf(obj["payment_intent"])
		amt, _, err := readInt64Strict(obj, "amount")
		if err != nil {
			return nil, fmt.Errorf("%w: invalid stripe dispute amount: %v", ErrInvalidPayload, err)
		}
		meta := cloneMetadata(asMap(obj["metadata"]))
		setMetaIfNonEmpty(meta, "dispute_id", dispID)
		setMetaIfNonEmpty(meta, "reason", readStr(obj, "reason"))

		return &NormalizedEvent{
			Provider:    ProviderStripe,
			EventID:     eventID,
			EventType:   eventType,
			Kind:        KindDispute,
			OrderID:     firstNonEmpty(chargeID, dispID),
			AmountCents: amt,
			Currency:    normCurrency(readStr(obj, "currency")),
			Status:      readStr(obj, "status"),
			OccurredAt:  occurredAt,
			PaymentRefs: uniqueNonEmpty(chargeID, pi, dispID),
			Metadata:    meta,
			RawPayload:  cloneBytes(body),
		}, nil

	case "payment_intent.succeeded", "payment_intent.payment_failed":
		piID := readStr(obj, "id")
		kind := KindPurchase
		if eventType == "payment_intent.payment_failed" {
			kind = KindPaymentFailed
		}
		amt, ok, err := readInt64Strict(obj, "amount_received")
		if err != nil {
			return nil, fmt.Errorf("%w: invalid stripe amount_received: %v", ErrInvalidPayload, err)
		}
		if !ok || amt == 0 {
			amt, _, err = readInt64Strict(obj, "amount")
			if err != nil {
				return nil, fmt.Errorf("%w: invalid stripe amount: %v", ErrInvalidPayload, err)
			}
		}
		objMeta := asMap(obj["metadata"])
		return &NormalizedEvent{
			Provider:      ProviderStripe,
			EventID:       eventID,
			EventType:     eventType,
			Kind:          kind,
			OrderID:       piID,
			CustomerID:    idOf(obj["customer"]),
			CustomerEmail: readStr(obj, "receipt_email"),
			ProductID:     firstNonEmpty(readStr(objMeta, "product_id"), readStr(objMeta, "productId")),
			AmountCents:   amt,
			Currency:      normCurrency(readStr(obj, "currency")),
			Status:        readStr(obj, "status"),
			OccurredAt:    occurredAt,
			PaymentRefs:   uniqueNonEmpty(piID, idOf(obj["invoice"]), idOf(obj["latest_charge"])),
			Metadata:      cloneMetadata(objMeta),
			RawPayload:    cloneBytes(body),
		}, nil

	default:
		return &NormalizedEvent{
			Provider:   ProviderStripe,
			EventID:    eventID,
			EventType:  eventType,
			Kind:       KindIgnored,
			OccurredAt: occurredAt,
			RawPayload: cloneBytes(body),
		}, nil
	}
}

func extractStripeProductID(session map[string]any) string {
	if li := asMap(session["line_items"]); li != nil {
		if arr, ok := li["data"].([]any); ok && len(arr) > 0 {
			if first := asMap(arr[0]); first != nil {
				if price := asMap(first["price"]); price != nil {
					if pid := idOf(price["product"]); pid != "" {
						return pid
					}
				}
			}
		}
	}
	if meta := asMap(session["metadata"]); meta != nil {
		for _, k := range []string{"product_id", "productId", "perkz_product_id"} {
			if s := readStr(meta, k); s != "" {
				return s
			}
		}
	}
	return ""
}

func extractStripeInvoiceSubID(obj map[string]any) string {
	if subID := idOf(obj["subscription"]); subID != "" {
		return subID
	}
	if parent := asMap(obj["parent"]); parent != nil {
		if sd := asMap(parent["subscription_details"]); sd != nil {
			if subID := idOf(sd["subscription"]); subID != "" {
				return subID
			}
		}
	}
	if lines := asMap(obj["lines"]); lines != nil {
		if arr, ok := lines["data"].([]any); ok {
			for _, item := range arr {
				if line := asMap(item); line != nil {
					if subID := idOf(line["subscription"]); subID != "" {
						return subID
					}
				}
			}
		}
	}
	return ""
}

func extractStripeInvoiceLineInfo(obj map[string]any) (string, *time.Time) {
	lines := asMap(obj["lines"])
	if lines == nil {
		return "", nil
	}
	arr, ok := lines["data"].([]any)
	if !ok || len(arr) == 0 {
		return "", nil
	}
	first := asMap(arr[0])
	if first == nil {
		return "", nil
	}
	var prodID string
	if price := asMap(first["price"]); price != nil {
		prodID = idOf(price["product"])
	}
	var periodEnd *time.Time
	if period := asMap(first["period"]); period != nil {
		periodEnd = unixTimePtr(period["end"])
	}
	return prodID, periodEnd
}

// extractStripeSubscriptionPeriodEnd supports both legacy top-level current_period_end
// and Stripe 2025-03-31 Basil item-level items.data[*].current_period_end.
// For multi-item subscriptions with differing billing periods, it selects the latest
// (maximum) item period end so entitlement coverage is not prematurely truncated.
func extractStripeSubscriptionPeriodEnd(obj map[string]any) *time.Time {
	if top := unixTimePtr(obj["current_period_end"]); top != nil {
		return top
	}
	items := asMap(obj["items"])
	if items == nil {
		return nil
	}
	arr, ok := items["data"].([]any)
	if !ok {
		return nil
	}
	var latest *time.Time
	for _, rawItem := range arr {
		item := asMap(rawItem)
		if item == nil {
			continue
		}
		t := unixTimePtr(item["current_period_end"])
		if t != nil && (latest == nil || t.After(*latest)) {
			latest = t
		}
	}
	return latest
}

func extractStripeSubscriptionItem(obj map[string]any) (string, int64) {
	items := asMap(obj["items"])
	if items == nil {
		return "", 0
	}
	arr, ok := items["data"].([]any)
	if !ok || len(arr) == 0 {
		return "", 0
	}
	first := asMap(arr[0])
	if first == nil {
		return "", 0
	}
	price := asMap(first["price"])
	if price == nil {
		return "", 0
	}
	amt, _ := readInt64(price, "unit_amount")
	return idOf(price["product"]), amt
}

// =============================================================================
// LemonSqueezy Normalizer
// =============================================================================

// NormalizeLemonSqueezy converts a LemonSqueezy JSON:API webhook into a NormalizedEvent.
func NormalizeLemonSqueezy(_ http.Header, body []byte) (*NormalizedEvent, error) {
	parsed, err := decodeJSONMap(body)
	if err != nil || parsed == nil {
		return nil, fmt.Errorf("%w: invalid lemonsqueezy webhook payload", ErrInvalidPayload)
	}
	meta := asMap(parsed["meta"])
	data := asMap(parsed["data"])
	if meta == nil || data == nil {
		return nil, fmt.Errorf("%w: lemonsqueezy payload missing meta or data", ErrInvalidPayload)
	}
	attrs := asMap(data["attributes"])
	if attrs == nil {
		attrs = map[string]any{}
	}
	orderItem := asMap(attrs["first_order_item"])

	eventName := readStr(meta, "event_name")
	if eventName == "" {
		return nil, fmt.Errorf("%w: lemonsqueezy payload missing meta.event_name", ErrInvalidPayload)
	}

	dataID := readStringOrNum(data, "id")
	dataType := readStr(data, "type")
	status := strings.ToLower(readStr(attrs, "status"))
	cancelledFlag := readBool(attrs, "cancelled")

	updatedAtStr := firstNonEmpty(readStr(attrs, "updated_at"), readStr(attrs, "created_at"))
	eventID := readStr(meta, "webhook_id")
	if eventID == "" {
		eventID = fmt.Sprintf("%s:%s:%s", eventName, dataID, updatedAtStr)
	}

	var kind EventKind
	switch eventName {
	case "order_created":
		kind = KindPurchase
	case "order_refunded", "subscription_payment_refunded":
		if status == "partial_refund" || status == "partially_refunded" {
			kind = KindPartialRefund
		} else {
			kind = KindRefund
		}
	case "subscription_created":
		kind = KindSubscriptionCreated
	case "subscription_updated":
		switch {
		case status == "expired":
			kind = KindSubscriptionExpired
		case status == "paused":
			kind = KindSubscriptionPaused
		case cancelledFlag || status == "cancelled":
			kind = KindSubscriptionCancelScheduled
		default:
			kind = KindSubscriptionUpdated
		}
	case "subscription_cancelled":
		kind = KindSubscriptionCancelScheduled
	case "subscription_paused":
		kind = KindSubscriptionPaused
		if status == "" {
			status = "paused"
		}
	case "subscription_unpaused", "subscription_resumed":
		kind = KindSubscriptionResumed
		if status == "" {
			status = "active"
		}
	case "subscription_expired":
		kind = KindSubscriptionExpired
		if status == "" {
			status = "expired"
		}
	case "subscription_payment_success":
		kind = KindRenewal
	case "subscription_payment_failed":
		kind = KindPaymentFailed
	default:
		kind = KindIgnored
	}

	var subID string
	switch {
	case dataType == "subscriptions":
		subID = dataID
	case readStringOrNum(attrs, "subscription_id") != "":
		subID = readStringOrNum(attrs, "subscription_id")
	case strings.HasPrefix(eventName, "subscription_") && dataType != "subscription-invoices":
		subID = dataID
	}

	orderID := firstNonEmpty(readStringOrNum(attrs, "order_id"), dataID)
	email := firstNonEmpty(readStr(attrs, "user_email"), readStr(attrs, "customer_email"))
	productID := firstNonEmpty(
		readStringOrNum(orderItem, "product_id"),
		readStringOrNum(attrs, "product_id"),
		readStringOrNum(attrs, "variant_id"),
	)
	amt, ok, err := readInt64Strict(attrs, "total")
	if err != nil {
		return nil, fmt.Errorf("%w: invalid lemonsqueezy total: %v", ErrInvalidPayload, err)
	}
	if !ok {
		amt, _, err = readInt64Strict(attrs, "subtotal")
		if err != nil {
			return nil, fmt.Errorf("%w: invalid lemonsqueezy subtotal: %v", ErrInvalidPayload, err)
		}
	}
	var refundedCents int64
	refundCumulative := false
	if kind == KindRefund || kind == KindPartialRefund {
		r, hasRef, err := readInt64Strict(attrs, "refunded_amount")
		if err != nil {
			return nil, fmt.Errorf("%w: invalid lemonsqueezy refunded_amount: %v", ErrInvalidPayload, err)
		}
		if hasRef && r > 0 {
			refundedCents = r
			refundCumulative = true
			if kind == KindRefund && amt > 0 && refundedCents < amt {
				kind = KindPartialRefund
			}
		} else {
			refundedCents = amt
		}
	}

	var occurredAt time.Time
	if kind == KindRefund || kind == KindPartialRefund || !strings.HasSuffix(eventName, "_created") {
		occurredAt = firstNonZeroTime(
			parseAnyTime(attrs["refunded_at"]),
			parseAnyTime(attrs["updated_at"]),
			parseAnyTime(attrs["created_at"]),
			time.Now().UTC(),
		)
	} else {
		occurredAt = firstNonZeroTime(parseAnyTime(attrs["created_at"]), parseAnyTime(attrs["updated_at"]), time.Now().UTC())
	}
	modifiedAt := parseAnyTime(updatedAtStr)
	renewsAt := parseAnyTime(attrs["renews_at"])
	endsAt := parseAnyTime(attrs["ends_at"])

	var refs []string
	if orderID != "" {
		refs = append(refs, orderID)
	}
	if dataID != "" && dataType != "subscriptions" {
		refs = append(refs, dataID)
	}

	evMeta := map[string]any{}
	if cd := asMap(meta["custom_data"]); cd != nil {
		for k, v := range cd {
			evMeta[k] = v
		}
	}
	setMetaIfNonEmpty(evMeta, "store_id", readStringOrNum(attrs, "store_id"))
	setMetaIfNonEmpty(evMeta, "product_name", firstNonEmpty(readStr(orderItem, "product_name"), readStr(attrs, "product_name")))
	setMetaIfNonEmpty(evMeta, "variant_id", firstNonEmpty(readStringOrNum(orderItem, "variant_id"), readStringOrNum(attrs, "variant_id")))
	setMetaIfNonEmpty(evMeta, "license_key", readStr(attrs, "license_key"))

	return &NormalizedEvent{
		Provider:               ProviderLemonSqueezy,
		EventID:                eventID,
		EventType:              eventName,
		Kind:                   kind,
		OrderID:                orderID,
		SubscriptionID:         subID,
		CustomerID:             readStringOrNum(attrs, "customer_id"),
		CustomerEmail:          email,
		ProductID:              productID,
		AmountCents:            amt,
		RefundedCents:          refundedCents,
		RefundAmountCumulative: refundCumulative,
		Currency:               normCurrency(readStr(attrs, "currency")),
		Status:                 status,
		IsRecurring:            strings.Contains(eventName, "subscription"),
		CancelAtPeriodEnd:      cancelledFlag,
		CurrentPeriodEnd:       renewsAt,
		EndsAt:                 endsAt,
		OccurredAt:             occurredAt,
		ModifiedAt:             modifiedAt,
		PaymentRefs:            uniqueNonEmpty(refs...),
		Metadata:               evMeta,
		RawPayload:             cloneBytes(body),
	}, nil
}

// =============================================================================
// Paddle Normalizers (Classic & Billing v2)
// =============================================================================

// NormalizePaddle auto-detects Paddle Billing v2 JSON (containing "event_type")
// versus Paddle Classic form-encoded or JSON alert payloads (containing "alert_name").
func NormalizePaddle(headers http.Header, body []byte) (*NormalizedEvent, error) {
	trimmed := bytes.TrimSpace(body)
	if len(trimmed) > 0 && trimmed[0] == '{' {
		var probe struct {
			EventType string `json:"event_type"`
			AlertName string `json:"alert_name"`
		}
		if err := json.Unmarshal(trimmed, &probe); err == nil {
			if probe.EventType != "" {
				return NormalizePaddleBilling(headers, body)
			}
			if probe.AlertName != "" {
				return NormalizePaddleClassicBody("application/json", body)
			}
		}
	}
	return NormalizePaddleClassicBody(headerContentType(headers), body)
}

// NormalizePaddleClassicBody parses a Paddle Classic webhook body encoded as either
// application/x-www-form-urlencoded or a flat JSON object.
func NormalizePaddleClassicBody(contentType string, body []byte) (*NormalizedEvent, error) {
	trimmed := bytes.TrimSpace(body)
	if len(trimmed) == 0 {
		return nil, fmt.Errorf("%w: empty paddle classic payload", ErrInvalidPayload)
	}
	fields := url.Values{}
	if strings.Contains(strings.ToLower(contentType), "application/json") || trimmed[0] == '{' {
		rawMap, err := decodeJSONMap(trimmed)
		if err != nil {
			return nil, fmt.Errorf("%w: invalid paddle classic JSON payload", ErrInvalidPayload)
		}
		for k, v := range rawMap {
			switch x := v.(type) {
			case string:
				fields.Set(k, x)
			case json.Number:
				fields.Set(k, x.String())
			case float64:
				fields.Set(k, strconv.FormatFloat(x, 'f', -1, 64))
			case bool:
				fields.Set(k, strconv.FormatBool(x))
			}
		}
	} else {
		parsed, err := url.ParseQuery(string(body))
		if err != nil {
			return nil, fmt.Errorf("%w: invalid paddle classic form body", ErrInvalidPayload)
		}
		fields = parsed
	}
	ev, err := NormalizePaddleClassic(fields)
	if err != nil {
		return nil, err
	}
	ev.RawPayload = cloneBytes(body)
	return ev, nil
}

// NormalizePaddleClassic converts Paddle Classic alert form fields into a NormalizedEvent.
func NormalizePaddleClassic(fields url.Values) (*NormalizedEvent, error) {
	alertName := strings.TrimSpace(fields.Get("alert_name"))
	if alertName == "" {
		return nil, fmt.Errorf("%w: paddle classic payload missing alert_name", ErrInvalidPayload)
	}
	alertID := normalizeDecimalID(strings.TrimSpace(fields.Get("alert_id")))
	if alertID == "" {
		alertID = strings.TrimSpace(fields.Get("alert_id"))
	}
	if alertID == "" {
		return nil, fmt.Errorf("%w: paddle classic payload missing alert_id", ErrMissingEventID)
	}

	status := strings.ToLower(strings.TrimSpace(fields.Get("status")))
	subID := strings.TrimSpace(fields.Get("subscription_id"))
	orderID := firstNonEmpty(
		strings.TrimSpace(fields.Get("order_id")),
		strings.TrimSpace(fields.Get("subscription_payment_id")),
		subID,
		alertID,
	)
	planID := firstNonEmpty(
		strings.TrimSpace(fields.Get("subscription_plan_id")),
		strings.TrimSpace(fields.Get("product_id")),
	)
	currency := normCurrency(fields.Get("currency"))
	occurredAt := firstNonZeroTime(parseAnyTime(fields.Get("event_time")), time.Now().UTC())
	nextBill := parseAnyTime(fields.Get("next_bill_date"))
	cancelEff := parseAnyTime(fields.Get("cancellation_effective_date"))

	var (
		amountCents   int64
		refundedCents int64
		err           error
		kind          EventKind
	)
	isRefundAlert := alertName == "payment_refunded" || alertName == "subscription_payment_refunded"
	if isRefundAlert {
		// Keep original sale total separate from partial refund amount so a partial refund
		// without sale_gross never infers TotalCents == RefundedCents and promotes to Full.
		if rawSale := strings.TrimSpace(fields.Get("sale_gross")); rawSale != "" {
			amountCents, err = parseMajorToMinorUnits(rawSale, currency)
			if err != nil {
				return nil, fmt.Errorf("%w: invalid paddle classic sale_gross: %v", ErrInvalidPayload, err)
			}
		}
	} else {
		rawAmt := firstNonEmpty(
			fields.Get("sale_gross"),
			fields.Get("amount"),
			fields.Get("unit_price"),
		)
		if rawAmt != "" {
			amountCents, err = parseMajorToMinorUnits(rawAmt, currency)
			if err != nil {
				return nil, fmt.Errorf("%w: invalid paddle classic amount: %v", ErrInvalidPayload, err)
			}
		}
	}

	switch alertName {
	case "payment_succeeded":
		kind = KindPurchase
	case "subscription_payment_succeeded":
		if strings.TrimSpace(fields.Get("initial_payment")) == "1" {
			kind = KindSubscriptionCreated
		} else {
			kind = KindRenewal
		}
	case "subscription_payment_failed":
		kind = KindPaymentFailed
	case "payment_refunded", "subscription_payment_refunded":
		refundType := strings.ToLower(strings.TrimSpace(fields.Get("refund_type")))
		if refundType == "partial" {
			kind = KindPartialRefund
		} else {
			kind = KindRefund
		}
		rawRef := firstNonEmpty(fields.Get("gross_refund"), fields.Get("amount"))
		if rawRef != "" {
			refundedCents, err = parseMajorToMinorUnits(rawRef, currency)
			if err != nil {
				return nil, fmt.Errorf("%w: invalid paddle classic gross_refund: %v", ErrInvalidPayload, err)
			}
		}
		if refundedCents == 0 && kind == KindRefund {
			refundedCents = amountCents
		}
	case "subscription_created":
		kind = KindSubscriptionCreated
		if status == "" {
			status = "active"
		}
	case "subscription_updated":
		switch status {
		case "paused":
			kind = KindSubscriptionPaused
		case "deleted", "cancelled", "canceled":
			kind = KindSubscriptionCanceled
		default:
			kind = KindSubscriptionUpdated
		}
	case "subscription_cancelled":
		kind = KindSubscriptionCanceled
		status = "canceled"
	case "payment_dispute_created", "payment_dispute_closed", "high_risk_transaction_created":
		kind = KindDispute
	default:
		kind = KindIgnored
	}

	meta := map[string]any{}
	if pt := strings.TrimSpace(fields.Get("passthrough")); pt != "" {
		var ptMap map[string]any
		if json.Unmarshal([]byte(pt), &ptMap) == nil && ptMap != nil {
			for k, v := range ptMap {
				meta[k] = v
			}
		} else {
			meta["passthrough"] = pt
		}
	}
	setMetaIfNonEmpty(meta, "alert_id", alertID)
	setMetaIfNonEmpty(meta, "refund_type", strings.TrimSpace(fields.Get("refund_type")))
	setMetaIfNonEmpty(meta, "paused_reason", strings.TrimSpace(fields.Get("paused_reason")))

	return &NormalizedEvent{
		Provider:         ProviderPaddleClassic,
		EventID:          alertID,
		EventType:        alertName,
		Kind:             kind,
		OrderID:          orderID,
		SubscriptionID:   subID,
		CustomerID:       strings.TrimSpace(fields.Get("user_id")),
		CustomerEmail:    strings.TrimSpace(fields.Get("email")),
		ProductID:        planID,
		AmountCents:      amountCents,
		RefundedCents:    refundedCents,
		Currency:         currency,
		Status:           status,
		IsRecurring:      subID != "" || strings.HasPrefix(alertName, "subscription_"),
		CurrentPeriodEnd: nextBill,
		EndsAt:           cancelEff,
		OccurredAt:       occurredAt,
		PaymentRefs:      uniqueNonEmpty(orderID, strings.TrimSpace(fields.Get("subscription_payment_id")), strings.TrimSpace(fields.Get("checkout_id"))),
		Metadata:         meta,
	}, nil
}

// NormalizePaddleBilling converts a Paddle Billing (v2) JSON webhook into a NormalizedEvent.
func NormalizePaddleBilling(_ http.Header, body []byte) (*NormalizedEvent, error) {
	parsed, err := decodeJSONMap(body)
	if err != nil || parsed == nil {
		return nil, fmt.Errorf("%w: invalid paddle billing webhook payload", ErrInvalidPayload)
	}
	eventType := readStr(parsed, "event_type")
	data := asMap(parsed["data"])
	if eventType == "" || data == nil {
		return nil, fmt.Errorf("%w: invalid paddle billing webhook payload", ErrInvalidPayload)
	}
	eventID := readStr(parsed, "event_id")
	if eventID == "" {
		eventID = fmt.Sprintf("%s:%s", eventType, readStr(data, "id"))
	}
	occurredAt := firstNonZeroTime(parseAnyTime(parsed["occurred_at"]), parseAnyTime(data["updated_at"]), parseAnyTime(data["created_at"]), time.Now().UTC())
	modifiedAt := parseAnyTime(data["updated_at"])
	status := strings.ToLower(readStr(data, "status"))
	currency := normCurrency(readStr(data, "currency_code"))

	customerID := readStr(data, "customer_id")
	email := firstNonEmpty(readStr(data, "customer_email"), readStr(asMap(data["customer"]), "email"))
	customData := cloneMetadata(asMap(data["custom_data"]))

	var (
		kind              EventKind
		orderID           string
		subID             string
		productID         string
		amountCents       int64
		refundedCents     int64
		refundID          string
		cancelAtPeriodEnd bool
		periodEnd         *time.Time
		endsAt            *time.Time
		refs              []string
	)

	switch eventType {
	case "transaction.completed", "transaction.paid":
		orderID = readStr(data, "id")
		subID = readStr(data, "subscription_id")
		origin := readStr(data, "origin")
		switch {
		case origin == "subscription_recurring":
			kind = KindRenewal
		case subID != "":
			kind = KindSubscriptionCreated
		default:
			kind = KindPurchase
		}
		productID = extractPaddleBillingProductID(data)
		amountCents, err = extractPaddleBillingTotalCentsStrict(data)
		if err != nil {
			return nil, fmt.Errorf("%w: invalid paddle billing transaction total: %v", ErrInvalidPayload, err)
		}
		refs = uniqueNonEmpty(orderID, readStr(data, "invoice_id"))

	case "transaction.payment_failed":
		orderID = readStr(data, "id")
		subID = readStr(data, "subscription_id")
		kind = KindPaymentFailed
		productID = extractPaddleBillingProductID(data)
		amountCents, err = extractPaddleBillingTotalCentsStrict(data)
		if err != nil {
			return nil, fmt.Errorf("%w: invalid paddle billing payment_failed total: %v", ErrInvalidPayload, err)
		}
		refs = uniqueNonEmpty(orderID, readStr(data, "invoice_id"))

	case "adjustment.created", "adjustment.updated":
		adjID := readStr(data, "id")
		txnID := readStr(data, "transaction_id")
		subID = readStr(data, "subscription_id")
		orderID = firstNonEmpty(txnID, adjID)
		action := strings.ToLower(readStr(data, "action"))
		adjType := strings.ToLower(readStr(data, "type"))
		adjTotal, err := extractPaddleBillingTotalCentsStrict(data)
		if err != nil {
			return nil, fmt.Errorf("%w: invalid paddle billing adjustment total: %v", ErrInvalidPayload, err)
		}
		if action == "chargeback" || action == "chargeback_warning" {
			kind = KindDispute
			amountCents = adjTotal
		} else if action == "refund" || action == "credit" {
			// Only apply financial refunds when the adjustment is approved (or status is absent
			// in legacy/minimal payloads). Pending, rejected, or reversed adjustments are ignored.
			if status != "" && status != "approved" {
				kind = KindIgnored
			} else {
				refundID = adjID
				refundedCents = adjTotal
				if adjType == "partial" {
					kind = KindPartialRefund
					// Do NOT set AmountCents (original transaction total) to the partial adjustment
					// total, or mergeTombstones would erroneously promote partial -> full.
					amountCents = 0
				} else {
					kind = KindRefund
					amountCents = adjTotal
				}
			}
		} else {
			kind = KindIgnored
		}
		refs = uniqueNonEmpty(txnID, adjID)
		setMetaIfNonEmpty(customData, "adjustment_id", adjID)
		setMetaIfNonEmpty(customData, "adjustment_action", action)
		setMetaIfNonEmpty(customData, "adjustment_status", status)
		setMetaIfNonEmpty(customData, "adjustment_reason", readStr(data, "reason"))

	case "subscription.created",
		"subscription.activated",
		"subscription.updated",
		"subscription.past_due",
		"subscription.paused",
		"subscription.resumed",
		"subscription.canceled":
		subID = readStr(data, "id")
		orderID = subID
		productID = extractPaddleBillingProductID(data)
		if cbp := asMap(data["current_billing_period"]); cbp != nil {
			periodEnd = parseAnyTime(cbp["ends_at"])
		}
		if sc := asMap(data["scheduled_change"]); sc != nil {
			if strings.ToLower(readStr(sc, "action")) == "cancel" {
				cancelAtPeriodEnd = true
				endsAt = parseAnyTime(sc["effective_at"])
			}
		}
		if endsAt == nil {
			endsAt = parseAnyTime(data["canceled_at"])
		}

		switch eventType {
		case "subscription.created", "subscription.activated":
			kind = KindSubscriptionCreated
			if status == "" {
				status = "active"
			}
		case "subscription.past_due":
			kind = KindSubscriptionUpdated
			status = "past_due"
		case "subscription.paused":
			kind = KindSubscriptionPaused
			status = "paused"
		case "subscription.resumed":
			kind = KindSubscriptionResumed
			status = "active"
		case "subscription.canceled":
			kind = KindSubscriptionCanceled
			status = "canceled"
		case "subscription.updated":
			switch {
			case status == "canceled":
				kind = KindSubscriptionCanceled
			case status == "paused":
				kind = KindSubscriptionPaused
			case cancelAtPeriodEnd:
				kind = KindSubscriptionCancelScheduled
			default:
				kind = KindSubscriptionUpdated
			}
		}

	default:
		kind = KindIgnored
	}

	return &NormalizedEvent{
		Provider:          ProviderPaddleBilling,
		EventID:           eventID,
		EventType:         eventType,
		Kind:              kind,
		OrderID:           orderID,
		SubscriptionID:    subID,
		CustomerID:        customerID,
		CustomerEmail:     email,
		ProductID:         productID,
		AmountCents:       amountCents,
		RefundedCents:     refundedCents,
		RefundID:          refundID,
		Currency:          currency,
		Status:            status,
		IsRecurring:       subID != "" || strings.HasPrefix(eventType, "subscription."),
		CancelAtPeriodEnd: cancelAtPeriodEnd,
		CurrentPeriodEnd:  periodEnd,
		EndsAt:            endsAt,
		OccurredAt:        occurredAt,
		ModifiedAt:        modifiedAt,
		PaymentRefs:       refs,
		Metadata:          customData,
		RawPayload:        cloneBytes(body),
	}, nil
}

func extractPaddleBillingProductID(data map[string]any) string {
	items, ok := data["items"].([]any)
	if !ok || len(items) == 0 {
		return ""
	}
	first := asMap(items[0])
	if first == nil {
		return ""
	}
	if price := asMap(first["price"]); price != nil {
		if pid := readStr(price, "product_id"); pid != "" {
			return pid
		}
		if pid := readStr(price, "id"); pid != "" {
			return pid
		}
	}
	if prod := asMap(first["product"]); prod != nil {
		return readStr(prod, "id")
	}
	return ""
}

func extractPaddleBillingTotalCentsStrict(data map[string]any) (int64, error) {
	if details := asMap(data["details"]); details != nil {
		if totals := asMap(details["totals"]); totals != nil {
			if raw, ok := totals["total"]; ok && raw != nil {
				return parseMinorInt64Strict(raw)
			}
			if raw, ok := totals["grand_total"]; ok && raw != nil {
				return parseMinorInt64Strict(raw)
			}
		}
	}
	if totals := asMap(data["totals"]); totals != nil {
		if raw, ok := totals["total"]; ok && raw != nil {
			return parseMinorInt64Strict(raw)
		}
	}
	return 0, nil
}

// =============================================================================
// Parsing Helpers
// =============================================================================

func decodeJSONMap(body []byte) (map[string]any, error) {
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	var m map[string]any
	if err := dec.Decode(&m); err != nil {
		return nil, err
	}
	return m, nil
}

func asMap(v any) map[string]any {
	if m, ok := v.(map[string]any); ok {
		return m
	}
	return nil
}

func readStr(m map[string]any, key string) string {
	if m == nil {
		return ""
	}
	if s, ok := m[key].(string); ok {
		return strings.TrimSpace(s)
	}
	return ""
}

func readBool(m map[string]any, key string) bool {
	if m == nil {
		return false
	}
	b, _ := m[key].(bool)
	return b
}

func readStringOrNum(m map[string]any, key string) string {
	if m == nil {
		return ""
	}
	switch v := m[key].(type) {
	case string:
		return strings.TrimSpace(v)
	case json.Number:
		return strings.TrimSpace(v.String())
	case float64:
		if !math.IsNaN(v) && !math.IsInf(v, 0) && math.Trunc(v) == v {
			return strconv.FormatInt(int64(v), 10)
		}
	case int64:
		return strconv.FormatInt(v, 10)
	case int:
		return strconv.Itoa(v)
	}
	return ""
}

func readInt64(m map[string]any, key string) (int64, bool) {
	n, present, err := readInt64Strict(m, key)
	if err != nil || !present {
		return 0, false
	}
	return n, true
}

func readInt64Strict(m map[string]any, key string) (int64, bool, error) {
	if m == nil {
		return 0, false, nil
	}
	raw, exists := m[key]
	if !exists || raw == nil {
		return 0, false, nil
	}
	if s, ok := raw.(string); ok && strings.TrimSpace(s) == "" {
		return 0, false, nil
	}
	n, err := parseMinorInt64Strict(raw)
	if err != nil {
		return 0, true, err
	}
	return n, true, nil
}

func parseMinorInt64Strict(v any) (int64, error) {
	switch x := v.(type) {
	case json.Number:
		s := strings.TrimSpace(x.String())
		n, err := strconv.ParseInt(s, 10, 64)
		if err != nil {
			return 0, fmt.Errorf("invalid integer number %q: %w", s, err)
		}
		return n, nil
	case string:
		s := strings.TrimSpace(x)
		n, err := strconv.ParseInt(s, 10, 64)
		if err != nil {
			return 0, fmt.Errorf("invalid integer string %q: %w", s, err)
		}
		return n, nil
	case float64:
		if math.IsNaN(x) || math.IsInf(x, 0) || math.Trunc(x) != x {
			return 0, fmt.Errorf("non-integer numeric value %v", x)
		}
		if x < float64(math.MinInt64) || x >= -float64(math.MinInt64) {
			return 0, fmt.Errorf("integer overflow for value %v", x)
		}
		return int64(x), nil
	case int64:
		return x, nil
	case int:
		return int64(x), nil
	default:
		return 0, fmt.Errorf("unsupported integer type %T", v)
	}
}

func currencyMinorUnits(currency string) int {
	switch strings.ToUpper(strings.TrimSpace(currency)) {
	case "BIF", "CLP", "DJF", "GNF", "ISK", "JPY", "KMF", "KRW", "MGA", "PYG", "RWF", "UGX", "VND", "VUV", "XAF", "XOF", "XPF":
		return 0
	case "BHD", "JOD", "KWD", "OMR", "TND":
		return 3
	default:
		return 2
	}
}

// parseMajorToMinorUnits converts an exact major-unit decimal string (e.g. "14.99" USD,
// "1000" JPY, "1.250" KWD) into integer minor units using checked arithmetic and strict
// precision validation.
func parseMajorToMinorUnits(raw, currency string) (int64, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return 0, nil
	}
	neg := false
	switch s[0] {
	case '-':
		neg = true
		s = s[1:]
	case '+':
		s = s[1:]
	}
	if s == "" {
		return 0, fmt.Errorf("empty monetary amount %q", raw)
	}
	if strings.Count(s, ".") > 1 {
		return 0, fmt.Errorf("malformed monetary amount %q", raw)
	}
	parts := strings.SplitN(s, ".", 2)
	wholeStr := parts[0]
	fracStr := ""
	if len(parts) == 2 {
		fracStr = parts[1]
	}
	if wholeStr == "" && fracStr == "" {
		return 0, fmt.Errorf("malformed monetary amount %q", raw)
	}
	for _, r := range wholeStr {
		if r < '0' || r > '9' {
			return 0, fmt.Errorf("invalid digit in monetary amount %q", raw)
		}
	}
	for _, r := range fracStr {
		if r < '0' || r > '9' {
			return 0, fmt.Errorf("invalid fractional digit in monetary amount %q", raw)
		}
	}

	decimals := currencyMinorUnits(currency)
	if len(fracStr) > decimals {
		return 0, fmt.Errorf("monetary amount %q exceeds %d minor-unit decimals for %s", raw, decimals, normCurrency(currency))
	}

	var whole uint64
	if wholeStr != "" {
		var err error
		whole, err = strconv.ParseUint(wholeStr, 10, 64)
		if err != nil {
			return 0, fmt.Errorf("monetary amount overflow %q: %w", raw, err)
		}
	}

	var scale uint64 = 1
	for i := 0; i < decimals; i++ {
		scale *= 10
	}

	var frac uint64
	if fracStr != "" {
		padded := fracStr + strings.Repeat("0", decimals-len(fracStr))
		var err error
		frac, err = strconv.ParseUint(padded, 10, 64)
		if err != nil {
			return 0, fmt.Errorf("monetary fraction overflow %q: %w", raw, err)
		}
	}

	var maxMag uint64 = math.MaxInt64
	if neg {
		maxMag = math.MaxInt64 + 1
	}
	if whole > (maxMag-frac)/scale {
		return 0, fmt.Errorf("monetary amount %q overflows int64 minor units", raw)
	}
	mag := whole*scale + frac
	if neg {
		if mag == math.MaxInt64+1 {
			return math.MinInt64, nil
		}
		return -int64(mag), nil
	}
	return int64(mag), nil
}

func idOf(v any) string {
	switch x := v.(type) {
	case string:
		return strings.TrimSpace(x)
	case map[string]any:
		return readStr(x, "id")
	}
	return ""
}

func normCurrency(raw string) string {
	c := strings.ToUpper(strings.TrimSpace(raw))
	if c == "" {
		return "USD"
	}
	return c
}

func normalizeDecimalID(raw string) string {
	if raw == "" {
		return ""
	}
	for _, r := range raw {
		if r < '0' || r > '9' {
			return ""
		}
	}
	trimmed := strings.TrimLeft(raw, "0")
	if trimmed == "" {
		return "0"
	}
	return trimmed
}

func parseAnyTime(v any) *time.Time {
	if v == nil {
		return nil
	}
	switch t := v.(type) {
	case time.Time:
		if t.IsZero() {
			return nil
		}
		u := t.UTC()
		return &u
	case *time.Time:
		if t == nil || t.IsZero() {
			return nil
		}
		u := t.UTC()
		return &u
	case string:
		s := strings.TrimSpace(t)
		if s == "" {
			return nil
		}
		for _, layout := range []string{
			time.RFC3339Nano,
			time.RFC3339,
			"2006-01-02T15:04:05.999999Z",
			"2006-01-02 15:04:05",
			"2006-01-02",
		} {
			if parsed, err := time.Parse(layout, s); err == nil {
				u := parsed.UTC()
				return &u
			}
		}
	case json.Number:
		if n, err := t.Int64(); err == nil && n > 0 {
			u := time.Unix(n, 0).UTC()
			return &u
		}
	case float64:
		if t > 0 {
			u := time.Unix(int64(t), 0).UTC()
			return &u
		}
	case int64:
		if t > 0 {
			u := time.Unix(t, 0).UTC()
			return &u
		}
	}
	return nil
}

func unixTimePtr(v any) *time.Time {
	n, ok := readInt64(map[string]any{"v": v}, "v")
	if !ok || n <= 0 {
		return nil
	}
	t := time.Unix(n, 0).UTC()
	return &t
}

func firstNonZeroTime(candidates ...any) time.Time {
	for _, c := range candidates {
		switch x := c.(type) {
		case time.Time:
			if !x.IsZero() {
				return x.UTC()
			}
		case *time.Time:
			if x != nil && !x.IsZero() {
				return x.UTC()
			}
		}
	}
	return time.Now().UTC()
}

func firstTimePtr(ptrs ...*time.Time) *time.Time {
	for _, p := range ptrs {
		if p != nil && !p.IsZero() {
			u := p.UTC()
			return &u
		}
	}
	return nil
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if s := strings.TrimSpace(v); s != "" {
			return s
		}
	}
	return ""
}

func cloneMetadata(src map[string]any) map[string]any {
	out := make(map[string]any, len(src))
	for k, v := range src {
		out[k] = v
	}
	return out
}

func setMetaIfNonEmpty(meta map[string]any, key, val string) {
	if trimmed := strings.TrimSpace(val); trimmed != "" {
		meta[key] = trimmed
	}
}

func cloneBytes(b []byte) []byte {
	if len(b) == 0 {
		return nil
	}
	cp := make([]byte, len(b))
	copy(cp, b)
	return cp
}

func headerContentType(h http.Header) string {
	if h == nil {
		return ""
	}
	return h.Get("Content-Type")
}
