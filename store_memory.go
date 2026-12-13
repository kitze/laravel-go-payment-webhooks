package paymentwebhooks

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"
)

const (
	// DefaultMemoryEventRetention is the default retention window for completed
	// webhook event logs in MemoryStore.
	DefaultMemoryEventRetention = 7 * 24 * time.Hour
	// DefaultMemoryMaxEvents is the default upper bound on retained completed
	// webhook event logs in MemoryStore.
	DefaultMemoryMaxEvents = 100_000
)

// MemoryStore is a thread-safe in-memory implementation of EventLogStore,
// LeaseEventLogStore, AtomicSubscriptionStore, and SettlementDedupStore,
// suitable for unit tests and single-instance applications.
type MemoryStore struct {
	mu                 sync.Mutex
	now                func() time.Time
	processingLease    time.Duration
	eventRetention     time.Duration
	maxEvents          int
	storeRawPayload    bool
	tombstoneRetention time.Duration
	events             map[string]*WebhookEventLog
	tombstones         map[string]*RefundTombstone
	refToOrderKey      map[string]string
	subscriptions      map[string]*SubscriptionRecord
	settlements        map[string]settlementRecord
	seq                uint64
}

type settlementRecord struct {
	eventID   string
	settledAt time.Time
}

var (
	_ EventLogStore           = (*MemoryStore)(nil)
	_ LeaseEventLogStore      = (*MemoryStore)(nil)
	_ AtomicSubscriptionStore = (*MemoryStore)(nil)
	_ SettlementDedupStore    = (*MemoryStore)(nil)
)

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

// WithMemoryProcessingLease sets the expiration duration for in-flight processing claims.
// Defaults to DefaultProcessingLease (5m).
func WithMemoryProcessingLease(d time.Duration) MemoryStoreOption {
	return func(s *MemoryStore) {
		if d > 0 {
			s.processingLease = d
		}
	}
}

// WithMemoryEventRetention sets how long completed (processed/failed) webhook event logs
// are retained before eviction. Set <= 0 to disable time-based eviction.
func WithMemoryEventRetention(d time.Duration) MemoryStoreOption {
	return func(s *MemoryStore) {
		s.eventRetention = d
	}
}

// WithMemoryMaxEvents caps the number of retained webhook event logs (active in-flight
// claims are never evicted). Set <= 0 to disable count-based eviction.
func WithMemoryMaxEvents(max int) MemoryStoreOption {
	return func(s *MemoryStore) {
		s.maxEvents = max
	}
}

// WithMemoryStoreRawPayload controls whether raw webhook payload bytes are kept in memory.
// PayloadHash is always retained for collision detection even when false.
func WithMemoryStoreRawPayload(keep bool) MemoryStoreOption {
	return func(s *MemoryStore) {
		s.storeRawPayload = keep
	}
}

// WithMemoryTombstoneRetention optionally expires refund tombstones older than d.
// Defaults to 0 (retained indefinitely).
func WithMemoryTombstoneRetention(d time.Duration) MemoryStoreOption {
	return func(s *MemoryStore) {
		s.tombstoneRetention = d
	}
}

// NewMemoryStore creates an initialized in-memory EventLogStore.
func NewMemoryStore(opts ...MemoryStoreOption) *MemoryStore {
	s := &MemoryStore{
		now:             func() time.Time { return time.Now().UTC() },
		processingLease: DefaultProcessingLease,
		eventRetention:  DefaultMemoryEventRetention,
		maxEvents:       DefaultMemoryMaxEvents,
		storeRawPayload: true,
		events:          make(map[string]*WebhookEventLog),
		tombstones:      make(map[string]*RefundTombstone),
		refToOrderKey:   make(map[string]string),
		subscriptions:   make(map[string]*SubscriptionRecord),
		settlements:     make(map[string]settlementRecord),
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

func (s *MemoryStore) leaseDuration() time.Duration {
	if s.processingLease > 0 {
		return s.processingLease
	}
	return DefaultProcessingLease
}

func eventCompositeKey(provider Provider, eventID string) string {
	return string(provider) + "\x00" + strings.TrimSpace(eventID)
}

func entityCompositeKey(provider Provider, id string) string {
	return string(provider) + "\x00" + strings.TrimSpace(id)
}

func isLeaseExpired(rec *WebhookEventLog, now time.Time, lease time.Duration) bool {
	if rec == nil || rec.Status != EventStatusProcessing {
		return false
	}
	if rec.LeaseExpiresAt != nil && !rec.LeaseExpiresAt.IsZero() {
		return !now.Before(rec.LeaseExpiresAt.UTC())
	}
	return lease > 0 && now.Sub(rec.UpdatedAt.UTC()) >= lease
}

func (s *MemoryStore) evictEventsLocked(now time.Time) {
	lease := s.leaseDuration()
	if s.eventRetention > 0 {
		cutoff := now.Add(-s.eventRetention)
		for k, rec := range s.events {
			if rec.Status == EventStatusProcessing && !isLeaseExpired(rec, now, lease) {
				continue
			}
			if rec.Status != EventStatusProcessing && rec.UpdatedAt.Before(cutoff) {
				delete(s.events, k)
			}
		}
		for k, sr := range s.settlements {
			if sr.settledAt.Before(cutoff) {
				delete(s.settlements, k)
			}
		}
	}
	if s.maxEvents > 0 && len(s.events) > s.maxEvents {
		type candidate struct {
			key       string
			updatedAt time.Time
		}
		var evictable []candidate
		for k, rec := range s.events {
			if rec.Status == EventStatusProcessing && !isLeaseExpired(rec, now, lease) {
				continue
			}
			if rec.Status != EventStatusProcessing {
				evictable = append(evictable, candidate{key: k, updatedAt: rec.UpdatedAt})
			}
		}
		sort.Slice(evictable, func(i, j int) bool {
			return evictable[i].updatedAt.Before(evictable[j].updatedAt)
		})
		excess := len(s.events) - s.maxEvents
		for i := 0; i < excess && i < len(evictable); i++ {
			delete(s.events, evictable[i].key)
		}
	}
}

func (s *MemoryStore) evictTombstonesLocked(now time.Time) {
	if s.tombstoneRetention <= 0 {
		return
	}
	cutoff := now.Add(-s.tombstoneRetention)
	for key, tomb := range s.tombstones {
		if tomb.RecordedAt.Before(cutoff) {
			delete(s.tombstones, key)
			for _, ref := range tomb.Refs {
				rk := entityCompositeKey(tomb.Provider, ref)
				if s.refToOrderKey[rk] == key {
					delete(s.refToOrderKey, rk)
				}
			}
		}
	}
}

// Acquire atomically claims (event.Provider, event.EventID) for processing with an expiring lease.
func (s *MemoryStore) Acquire(_ context.Context, event *NormalizedEvent) (AcquireResult, error) {
	if event == nil || strings.TrimSpace(event.EventID) == "" {
		return AcquireResult{}, ErrMissingEventID
	}
	key := eventCompositeKey(event.Provider, event.EventID)
	payloadHash := HashPayload(event.RawPayload)
	now := s.nowUTC()
	lease := s.leaseDuration()

	s.mu.Lock()
	defer s.mu.Unlock()

	s.evictEventsLocked(now)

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
			if !isLeaseExpired(existing, now, lease) {
				cp := cloneEventLog(existing)
				return AcquireResult{InProgress: true, Existing: &cp}, nil
			}
			// Lease expired: atomically reclaim with a new ownership token.
			token := newRandomLeaseToken()
			exp := now.Add(lease)
			existing.Status = EventStatusProcessing
			existing.Error = ""
			existing.Attempts++
			existing.UpdatedAt = now
			existing.LeaseToken = token
			existing.LeaseExpiresAt = &exp
			cp := cloneEventLog(existing)
			return AcquireResult{Acquired: true, LeaseToken: token, Existing: &cp}, nil
		case EventStatusFailed:
			// Allow retry after failure.
			token := newRandomLeaseToken()
			exp := now.Add(lease)
			existing.Status = EventStatusProcessing
			existing.Error = ""
			existing.Attempts++
			existing.UpdatedAt = now
			existing.LeaseToken = token
			existing.LeaseExpiresAt = &exp
			cp := cloneEventLog(existing)
			return AcquireResult{Acquired: true, LeaseToken: token, Existing: &cp}, nil
		}
	}

	s.seq++
	token := newRandomLeaseToken()
	exp := now.Add(lease)
	var rawCopy []byte
	if s.storeRawPayload {
		rawCopy = cloneBytes(event.RawPayload)
	}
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
		RawPayload:     rawCopy,
		Attempts:       1,
		LeaseToken:     token,
		LeaseExpiresAt: &exp,
		CreatedAt:      now,
		UpdatedAt:      now,
	}
	s.events[key] = rec
	cp := cloneEventLog(rec)
	return AcquireResult{Acquired: true, LeaseToken: token, Existing: &cp}, nil
}

// MarkProcessed marks the webhook event log as processed.
func (s *MemoryStore) MarkProcessed(_ context.Context, provider Provider, eventID string) error {
	key := eventCompositeKey(provider, eventID)
	now := s.nowUTC()

	s.mu.Lock()
	defer s.mu.Unlock()

	rec, ok := s.events[key]
	if !ok {
		return ErrEventNotFound
	}
	rec.Status = EventStatusProcessed
	rec.Error = ""
	rec.UpdatedAt = now
	rec.LeaseToken = ""
	rec.LeaseExpiresAt = nil
	t := now
	rec.ProcessedAt = &t
	return nil
}

// MarkProcessedWithLease marks the event processed only if still processing with leaseToken.
func (s *MemoryStore) MarkProcessedWithLease(_ context.Context, provider Provider, eventID, leaseToken string) error {
	key := eventCompositeKey(provider, eventID)
	now := s.nowUTC()

	s.mu.Lock()
	defer s.mu.Unlock()

	rec, ok := s.events[key]
	if !ok {
		return ErrEventNotFound
	}
	if rec.Status != EventStatusProcessing || rec.LeaseToken != leaseToken {
		return ErrLeaseLost
	}
	rec.Status = EventStatusProcessed
	rec.Error = ""
	rec.UpdatedAt = now
	rec.LeaseToken = ""
	rec.LeaseExpiresAt = nil
	t := now
	rec.ProcessedAt = &t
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
		return ErrEventNotFound
	}
	rec.Status = EventStatusFailed
	rec.Error = errMsg
	rec.UpdatedAt = now
	rec.LeaseToken = ""
	rec.LeaseExpiresAt = nil
	return nil
}

// MarkFailedWithLease marks the event failed only if still processing with leaseToken.
func (s *MemoryStore) MarkFailedWithLease(_ context.Context, provider Provider, eventID, leaseToken string, cause error) error {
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
		return ErrEventNotFound
	}
	if rec.Status != EventStatusProcessing || rec.LeaseToken != leaseToken {
		return ErrLeaseLost
	}
	rec.Status = EventStatusFailed
	rec.Error = errMsg
	rec.UpdatedAt = now
	rec.LeaseToken = ""
	rec.LeaseExpiresAt = nil
	return nil
}

// IsSettled checks whether a checkout settlement key has already been processed.
func (s *MemoryStore) IsSettled(_ context.Context, provider Provider, settlementKey string) (bool, error) {
	if strings.TrimSpace(settlementKey) == "" {
		return false, nil
	}
	key := entityCompositeKey(provider, settlementKey)
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.settlements[key]
	return ok, nil
}

// MarkSettled records a completed checkout settlement key.
func (s *MemoryStore) MarkSettled(_ context.Context, provider Provider, settlementKey, eventID string) error {
	if strings.TrimSpace(settlementKey) == "" {
		return nil
	}
	key := entityCompositeKey(provider, settlementKey)
	now := s.nowUTC()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.settlements == nil {
		s.settlements = make(map[string]settlementRecord)
	}
	s.settlements[key] = settlementRecord{eventID: eventID, settledAt: now}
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
// Prioritizes full refund tombstones over partial tombstones regardless of candidate order.
func (s *MemoryStore) IsRefunded(_ context.Context, provider Provider, orderID string, refs ...string) (bool, *RefundTombstone, error) {
	candidates := uniqueNonEmpty(append([]string{orderID}, refs...)...)
	if len(candidates) == 0 {
		return false, nil, nil
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	s.evictTombstonesLocked(s.nowUTC())

	var bestPartial *RefundTombstone
	for _, id := range candidates {
		directKey := entityCompositeKey(provider, id)
		var matched *RefundTombstone
		if t, ok := s.tombstones[directKey]; ok {
			matched = t
		} else if mappedKey, ok := s.refToOrderKey[directKey]; ok {
			if t, ok := s.tombstones[mappedKey]; ok {
				matched = t
			}
		}
		if matched == nil {
			continue
		}
		if matched.Full {
			cp := cloneTombstone(matched)
			return true, &cp, nil
		}
		if bestPartial == nil || matched.RecordedAt.After(bestPartial.RecordedAt) {
			cp := cloneTombstone(matched)
			bestPartial = &cp
		}
	}
	if bestPartial != nil {
		return false, bestPartial, nil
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
	s.evictTombstonesLocked(now)

	// Find ALL existing tombstones matching any overlapping reference so split
	// records that become linked are unified cleanly.
	matchedKeys := make([]string, 0, 2)
	seenKeys := make(map[string]struct{})
	for _, ref := range allRefs {
		k := entityCompositeKey(tombstone.Provider, ref)
		var targetKey string
		if _, ok := s.tombstones[k]; ok {
			targetKey = k
		} else if mapped, ok := s.refToOrderKey[k]; ok {
			if _, ok := s.tombstones[mapped]; ok {
				targetKey = mapped
			}
		}
		if targetKey != "" {
			if _, dup := seenKeys[targetKey]; !dup {
				seenKeys[targetKey] = struct{}{}
				matchedKeys = append(matchedKeys, targetKey)
			}
		}
	}

	var existingKey string
	var existing *RefundTombstone
	if len(matchedKeys) > 0 {
		sort.Strings(matchedKeys)
		existingKey = matchedKeys[0]
		combined := cloneTombstone(s.tombstones[existingKey])
		for _, extraKey := range matchedKeys[1:] {
			extra := s.tombstones[extraKey]
			combined = combineExistingTombstones(combined, *extra)
			delete(s.tombstones, extraKey)
		}
		existing = &combined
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

// GetSubscriptionState returns a deep copy of the persisted SubscriptionRecord or (nil, nil).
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
	return cloneSubscriptionRecord(rec), nil
}

// SaveSubscriptionState stores a deep copy of the updated monotonic SubscriptionRecord.
func (s *MemoryStore) SaveSubscriptionState(_ context.Context, provider Provider, subscriptionID string, record SubscriptionRecord) error {
	if strings.TrimSpace(subscriptionID) == "" {
		return nil
	}
	record.Provider = provider
	record.SubscriptionID = subscriptionID
	key := entityCompositeKey(provider, subscriptionID)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.subscriptions[key] = cloneSubscriptionRecord(&record)
	return nil
}

// TransitionSubscriptionState atomically reads, evaluates, and persists a subscription state transition.
func (s *MemoryStore) TransitionSubscriptionState(
	_ context.Context,
	provider Provider,
	subscriptionID string,
	tr SubscriptionTransition,
	policy StateMachinePolicy,
) (*SubscriptionRecord, SubscriptionRecord, bool, string, error) {
	if strings.TrimSpace(subscriptionID) == "" {
		return nil, SubscriptionRecord{}, false, "missing_subscription_id", nil
	}
	key := entityCompositeKey(provider, subscriptionID)
	s.mu.Lock()
	defer s.mu.Unlock()

	var cur *SubscriptionRecord
	if existing, ok := s.subscriptions[key]; ok {
		cur = cloneSubscriptionRecord(existing)
	}
	next, applied, reason := ApplySubscriptionTransition(cur, tr, policy)
	next.Provider = provider
	next.SubscriptionID = subscriptionID
	if applied {
		s.subscriptions[key] = cloneSubscriptionRecord(&next)
	}
	return cur, *cloneSubscriptionRecord(&next), applied, reason, nil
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

func combineExistingTombstones(base, extra RefundTombstone) RefundTombstone {
	out := cloneTombstone(&base)
	out.Refs = uniqueNonEmpty(append(append(out.Refs, extra.OrderID), extra.Refs...)...)
	if extra.TotalCents > out.TotalCents {
		out.TotalCents = extra.TotalCents
	}
	if out.Currency == "" {
		out.Currency = extra.Currency
	}
	if extra.Reason != "" && out.Reason == "" {
		out.Reason = extra.Reason
	}
	if extra.OccurredAt.After(out.OccurredAt) {
		out.OccurredAt = extra.OccurredAt
	}
	if extra.RecordedAt.After(out.RecordedAt) {
		out.RecordedAt = extra.RecordedAt
	}
	if extra.Full {
		out.Full = true
	}
	for _, pe := range extra.PartialEvents {
		if !hasPartialRecord(out.PartialEvents, pe.EventID, pe.RefundID) {
			out.PartialEvents = append(out.PartialEvents, pe)
		}
	}
	out.RefundedCents = recomputeRefundedCents(out.RefundedCents, extra.RefundedCents, out.PartialEvents)
	if out.Full && out.TotalCents > 0 && out.RefundedCents < out.TotalCents {
		out.RefundedCents = out.TotalCents
	}
	if out.TotalCents > 0 && out.RefundedCents >= out.TotalCents {
		out.Full = true
	}
	return out
}

func hasPartialRecord(records []PartialRefundRecord, eventID, refundID string) bool {
	for _, pe := range records {
		if refundID != "" && pe.RefundID == refundID {
			return true
		}
		if eventID != "" && pe.EventID == eventID {
			return true
		}
	}
	return false
}

func recomputeRefundedCents(current, incoming int64, records []PartialRefundRecord) int64 {
	var deltaSum int64
	var maxCumulative int64
	for _, pe := range records {
		if pe.Cumulative {
			if pe.Amount > maxCumulative {
				maxCumulative = pe.Amount
			}
		} else {
			deltaSum += pe.Amount
		}
	}
	best := current
	if incoming > best {
		best = incoming
	}
	if deltaSum > best {
		best = deltaSum
	}
	if maxCumulative > best {
		best = maxCumulative
	}
	return best
}

func mergeTombstones(existing *RefundTombstone, incoming RefundTombstone) RefundTombstone {
	if existing == nil {
		out := incoming
		out.Refs = uniqueNonEmpty(append([]string{out.OrderID}, out.Refs...)...)
		if !out.Full && (out.EventID != "" || out.RefundID != "") && len(out.PartialEvents) == 0 && out.RefundedCents > 0 {
			out.PartialEvents = []PartialRefundRecord{{
				EventID:    out.EventID,
				RefundID:   out.RefundID,
				Amount:     out.RefundedCents,
				Cumulative: out.Cumulative,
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

	// Partial refund merge:
	// - Cumulative providers (e.g. Stripe charge.amount_refunded) report total refunded to date,
	//   so we take the maximum authoritative snapshot rather than summing snapshots.
	// - Delta providers (e.g. Paddle adjustments) report individual refund deltas,
	//   deduplicated by stable RefundID (or EventID) before summing.
	seen := hasPartialRecord(out.PartialEvents, incoming.EventID, incoming.RefundID)
	if !seen {
		out.PartialEvents = append(out.PartialEvents, PartialRefundRecord{
			EventID:    incoming.EventID,
			RefundID:   incoming.RefundID,
			Amount:     incoming.RefundedCents,
			Cumulative: incoming.Cumulative,
			Currency:   incoming.Currency,
			Reason:     incoming.Reason,
			OccurredAt: incoming.OccurredAt,
		})
	}
	if incoming.Cumulative {
		if incoming.RefundedCents > out.RefundedCents {
			out.RefundedCents = incoming.RefundedCents
		}
	} else {
		out.RefundedCents = recomputeRefundedCents(out.RefundedCents, 0, out.PartialEvents)
	}
	if out.TotalCents > 0 && out.RefundedCents >= out.TotalCents {
		out.Full = true
	}
	return out
}

func cloneEventLog(in *WebhookEventLog) WebhookEventLog {
	out := *in
	out.RawPayload = cloneBytes(in.RawPayload)
	out.ProcessedAt = cloneTimePtr(in.ProcessedAt)
	out.LeaseExpiresAt = cloneTimePtr(in.LeaseExpiresAt)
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
