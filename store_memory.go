package paymentwebhooks

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"
)

// MemoryStore is a thread-safe in-memory implementation of EventLogStore,
// suitable for unit tests and single-instance applications.
type MemoryStore struct {
	mu            sync.Mutex
	now           func() time.Time
	events        map[string]*WebhookEventLog
	tombstones    map[string]*RefundTombstone
	refToOrderKey map[string]string
	subscriptions map[string]*SubscriptionRecord
	seq           uint64
}

// MemoryStoreOption configures a MemoryStore.
type MemoryStoreOption func(*MemoryStore)

// WithMemoryClock injects a deterministic clock into MemoryStore.
func WithMemoryClock(fn func() time.Time) MemoryStoreOption {
	return func(s *MemoryStore) {
		if fn != nil {
			s.now = fn
		}
	}
}

// NewMemoryStore creates an initialized in-memory EventLogStore.
func NewMemoryStore(opts ...MemoryStoreOption) *MemoryStore {
	s := &MemoryStore{
		now:           func() time.Time { return time.Now().UTC() },
		events:        make(map[string]*WebhookEventLog),
		tombstones:    make(map[string]*RefundTombstone),
		refToOrderKey: make(map[string]string),
		subscriptions: make(map[string]*SubscriptionRecord),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(s)
		}
	}
	return s
}

func (s *MemoryStore) nowUTC() time.Time {
	if s.now != nil {
		return s.now().UTC()
	}
	return time.Now().UTC()
}

func eventCompositeKey(provider Provider, eventID string) string {
	return string(provider) + "\x00" + strings.TrimSpace(eventID)
}

func entityCompositeKey(provider Provider, id string) string {
	return string(provider) + "\x00" + strings.TrimSpace(id)
}

// Acquire atomically claims (event.Provider, event.EventID) for processing.
func (s *MemoryStore) Acquire(_ context.Context, event *NormalizedEvent) (AcquireResult, error) {
	if event == nil || strings.TrimSpace(event.EventID) == "" {
		return AcquireResult{}, ErrMissingEventID
	}
	key := eventCompositeKey(event.Provider, event.EventID)
	payloadHash := HashPayload(event.RawPayload)
	now := s.nowUTC()

	s.mu.Lock()
	defer s.mu.Unlock()

	if existing, ok := s.events[key]; ok {
		if isEventCollision(existing.EventType, existing.PayloadHash, event.EventType, payloadHash) {
			cp := cloneEventLog(existing)
			return AcquireResult{Collision: true, Existing: &cp}, ErrEventCollision
		}
		switch existing.Status {
		case EventStatusProcessed:
			cp := cloneEventLog(existing)
			return AcquireResult{Duplicate: true, Existing: &cp}, nil
		case EventStatusProcessing:
			cp := cloneEventLog(existing)
			return AcquireResult{InProgress: true, Existing: &cp}, nil
		case EventStatusFailed:
			// Allow retry after failure.
			existing.Status = EventStatusProcessing
			existing.Error = ""
			existing.Attempts++
			existing.UpdatedAt = now
			cp := cloneEventLog(existing)
			return AcquireResult{Acquired: true, Existing: &cp}, nil
		}
	}

	s.seq++
	rec := &WebhookEventLog{
		ID:             fmt.Sprintf("evtlog_%d", s.seq),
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
	s.events[key] = rec
	cp := cloneEventLog(rec)
	return AcquireResult{Acquired: true, Existing: &cp}, nil
}

// MarkProcessed marks the webhook event log as processed.
func (s *MemoryStore) MarkProcessed(_ context.Context, provider Provider, eventID string) error {
	key := eventCompositeKey(provider, eventID)
	now := s.nowUTC()

	s.mu.Lock()
	defer s.mu.Unlock()

	rec, ok := s.events[key]
	if !ok {
		return nil
	}
	rec.Status = EventStatusProcessed
	rec.Error = ""
	rec.UpdatedAt = now
	rec.ProcessedAt = &now
	return nil
}

// MarkFailed marks the webhook event log as failed so subsequent provider retries can run.
func (s *MemoryStore) MarkFailed(_ context.Context, provider Provider, eventID string, cause error) error {
	key := eventCompositeKey(provider, eventID)
	now := s.nowUTC()
	errMsg := ""
	if cause != nil {
		errMsg = cause.Error()
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	rec, ok := s.events[key]
	if !ok {
		return nil
	}
	rec.Status = EventStatusFailed
	rec.Error = errMsg
	rec.UpdatedAt = now
	return nil
}

// GetEventLog returns a copy of the stored WebhookEventLog for inspection/tests.
func (s *MemoryStore) GetEventLog(provider Provider, eventID string) (*WebhookEventLog, bool) {
	key := eventCompositeKey(provider, eventID)
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, ok := s.events[key]
	if !ok {
		return nil, false
	}
	cp := cloneEventLog(rec)
	return &cp, true
}

// IsRefunded checks whether orderID or any of refs matches a recorded refund tombstone.
func (s *MemoryStore) IsRefunded(_ context.Context, provider Provider, orderID string, refs ...string) (bool, *RefundTombstone, error) {
	candidates := uniqueNonEmpty(append([]string{orderID}, refs...)...)
	if len(candidates) == 0 {
		return false, nil, nil
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	for _, id := range candidates {
		directKey := entityCompositeKey(provider, id)
		if t, ok := s.tombstones[directKey]; ok {
			cp := cloneTombstone(t)
			return cp.Full, &cp, nil
		}
		if mappedKey, ok := s.refToOrderKey[directKey]; ok {
			if t, ok := s.tombstones[mappedKey]; ok {
				cp := cloneTombstone(t)
				return cp.Full, &cp, nil
			}
		}
	}
	return false, nil, nil
}

// RecordRefundTombstone records or merges a full or partial refund tombstone.
func (s *MemoryStore) RecordRefundTombstone(_ context.Context, tombstone RefundTombstone) (*RefundTombstone, error) {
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

	s.mu.Lock()
	defer s.mu.Unlock()

	// Find any existing tombstone by OrderID or any cross-reference ID.
	var existingKey string
	var existing *RefundTombstone
	for _, ref := range allRefs {
		k := entityCompositeKey(tombstone.Provider, ref)
		if t, ok := s.tombstones[k]; ok {
			existingKey = k
			existing = t
			break
		}
		if mapped, ok := s.refToOrderKey[k]; ok {
			if t, ok := s.tombstones[mapped]; ok {
				existingKey = mapped
				existing = t
				break
			}
		}
	}

	merged := mergeTombstones(existing, tombstone)
	if existingKey == "" {
		existingKey = entityCompositeKey(merged.Provider, merged.OrderID)
	}
	s.tombstones[existingKey] = &merged
	for _, ref := range merged.Refs {
		s.refToOrderKey[entityCompositeKey(merged.Provider, ref)] = existingKey
	}

	cp := cloneTombstone(&merged)
	return &cp, nil
}

// GetSubscriptionState returns the persisted SubscriptionRecord or (nil, nil).
func (s *MemoryStore) GetSubscriptionState(_ context.Context, provider Provider, subscriptionID string) (*SubscriptionRecord, error) {
	if strings.TrimSpace(subscriptionID) == "" {
		return nil, nil
	}
	key := entityCompositeKey(provider, subscriptionID)
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, ok := s.subscriptions[key]
	if !ok {
		return nil, nil
	}
	cp := *rec
	return &cp, nil
}

// SaveSubscriptionState stores the updated monotonic SubscriptionRecord.
func (s *MemoryStore) SaveSubscriptionState(_ context.Context, provider Provider, subscriptionID string, record SubscriptionRecord) error {
	if strings.TrimSpace(subscriptionID) == "" {
		return nil
	}
	record.Provider = provider
	record.SubscriptionID = subscriptionID
	key := entityCompositeKey(provider, subscriptionID)
	s.mu.Lock()
	defer s.mu.Unlock()
	cp := record
	s.subscriptions[key] = &cp
	return nil
}

func isEventCollision(existingType, existingHash, incomingType, incomingHash string) bool {
	if existingType != "" && incomingType != "" && existingType != incomingType {
		return true
	}
	if existingHash != "" && incomingHash != "" && existingHash != incomingHash {
		return true
	}
	return false
}

func mergeTombstones(existing *RefundTombstone, incoming RefundTombstone) RefundTombstone {
	if existing == nil {
		out := incoming
		out.Refs = uniqueNonEmpty(append([]string{out.OrderID}, out.Refs...)...)
		if !out.Full && out.EventID != "" && len(out.PartialEvents) == 0 && out.RefundedCents > 0 {
			out.PartialEvents = []PartialRefundRecord{{
				EventID:    out.EventID,
				Amount:     out.RefundedCents,
				Currency:   out.Currency,
				Reason:     out.Reason,
				OccurredAt: out.OccurredAt,
			}}
		}
		if out.TotalCents > 0 && out.RefundedCents >= out.TotalCents {
			out.Full = true
		}
		return out
	}

	out := cloneTombstone(existing)
	out.Refs = uniqueNonEmpty(append(append(out.Refs, incoming.OrderID), incoming.Refs...)...)
	if incoming.TotalCents > out.TotalCents {
		out.TotalCents = incoming.TotalCents
	}
	if out.Currency == "" {
		out.Currency = incoming.Currency
	}
	if incoming.Reason != "" {
		out.Reason = incoming.Reason
	}
	if !incoming.OccurredAt.IsZero() && incoming.OccurredAt.After(out.OccurredAt) {
		out.OccurredAt = incoming.OccurredAt
	}

	if incoming.Full {
		out.Full = true
		if incoming.RefundedCents > out.RefundedCents {
			out.RefundedCents = incoming.RefundedCents
		}
		if out.TotalCents > 0 && out.RefundedCents < out.TotalCents {
			out.RefundedCents = out.TotalCents
		}
		if incoming.EventID != "" {
			out.EventID = incoming.EventID
		}
		return out
	}

	// Partial refund merge (deduped by EventID).
	seenEvent := false
	for _, pe := range out.PartialEvents {
		if incoming.EventID != "" && pe.EventID == incoming.EventID {
			seenEvent = true
			break
		}
	}
	if !seenEvent {
		amt := incoming.RefundedCents
		out.PartialEvents = append(out.PartialEvents, PartialRefundRecord{
			EventID:    incoming.EventID,
			Amount:     amt,
			Currency:   incoming.Currency,
			Reason:     incoming.Reason,
			OccurredAt: incoming.OccurredAt,
		})
		if amt > 0 {
			// If provider sends cumulative refunded amount (e.g. Stripe charge.amount_refunded),
			// keep the higher of cumulative sum vs reported cumulative amount cleanly when no
			// prior partial events existed, or sum distinct partial refund events.
			var sum int64
			for _, pe := range out.PartialEvents {
				sum += pe.Amount
			}
			if sum > out.RefundedCents {
				out.RefundedCents = sum
			}
		}
	}
	if out.TotalCents > 0 && out.RefundedCents >= out.TotalCents {
		out.Full = true
	}
	return out
}

func cloneEventLog(in *WebhookEventLog) WebhookEventLog {
	out := *in
	out.RawPayload = cloneBytes(in.RawPayload)
	if in.ProcessedAt != nil {
		t := *in.ProcessedAt
		out.ProcessedAt = &t
	}
	return out
}

func cloneTombstone(in *RefundTombstone) RefundTombstone {
	out := *in
	if len(in.Refs) > 0 {
		out.Refs = append([]string(nil), in.Refs...)
	}
	if len(in.PartialEvents) > 0 {
		out.PartialEvents = append([]PartialRefundRecord(nil), in.PartialEvents...)
	}
	return out
}
