package paymentwebhooks

import (
	"strings"
	"time"
)

// SubscriptionState represents the canonical monotonic lifecycle state of a subscription.
type SubscriptionState string

const (
	StateIncomplete      SubscriptionState = "incomplete"
	StateTrialing        SubscriptionState = "trialing"
	StateActive          SubscriptionState = "active"
	StatePastDue         SubscriptionState = "past_due"
	StatePaused          SubscriptionState = "paused"
	StateCancelScheduled SubscriptionState = "cancel_scheduled"
	StateCanceled        SubscriptionState = "canceled"
	StateExpired         SubscriptionState = "expired"
	StateRevoked         SubscriptionState = "revoked"
)

var statePrecedence = map[SubscriptionState]int{
	StateIncomplete:      10,
	StateTrialing:        30,
	StateActive:          40,
	StatePastDue:         50,
	StatePaused:          52,
	StateCancelScheduled: 55,
	StateCanceled:        60,
	StateExpired:         65,
	StateRevoked:         70,
}

// StateRank returns the monotonic precedence rank of a subscription state.
// Higher ranks win ties at equal event timestamps.
func StateRank(state SubscriptionState) int {
	return statePrecedence[state]
}

// IsTerminalState reports whether state is terminal (canceled, expired, or revoked).
func IsTerminalState(state SubscriptionState) bool {
	switch state {
	case StateCanceled, StateExpired, StateRevoked:
		return true
	default:
		return false
	}
}

// IsStrictlyTerminalState reports whether state is permanently irreversible (expired or revoked).
func IsStrictlyTerminalState(state SubscriptionState) bool {
	return state == StateExpired || state == StateRevoked
}

// RestrictionLevel returns 2 for restrictive revocation/expiration/cancel states,
// 1 for degraded states (past_due, paused), and 0 for active/trialing states.
func RestrictionLevel(state SubscriptionState) int {
	switch state {
	case StateRevoked, StateExpired, StateCanceled:
		return 2
	case StatePastDue, StatePaused, StateCancelScheduled:
		return 1
	default:
		return 0
	}
}

// ParseSubscriptionState maps provider-specific subscription status strings to canonical states.
func ParseSubscriptionState(raw string) (SubscriptionState, bool) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "incomplete":
		return StateIncomplete, true
	case "trialing", "on_trial":
		return StateTrialing, true
	case "active":
		return StateActive, true
	case "past_due", "unpaid":
		return StatePastDue, true
	case "paused":
		return StatePaused, true
	case "cancel_scheduled":
		return StateCancelScheduled, true
	case "canceled", "cancelled", "deleted":
		return StateCanceled, true
	case "expired", "incomplete_expired":
		return StateExpired, true
	case "revoked":
		return StateRevoked, true
	default:
		return "", false
	}
}

// SubscriptionRecord is the persisted monotonic cursor + state for a subscription.
type SubscriptionRecord struct {
	Provider         Provider          `json:"provider"`
	SubscriptionID   string            `json:"subscription_id"`
	State            SubscriptionState `json:"state"`
	ChangedAt        time.Time         `json:"changed_at"`
	ModifiedAt       *time.Time        `json:"modified_at,omitempty"`
	EventID          string            `json:"event_id,omitempty"`
	EventType        string            `json:"event_type,omitempty"`
	Rank             int               `json:"rank"`
	Restriction      int               `json:"restriction"`
	CurrentPeriodEnd *time.Time        `json:"current_period_end,omitempty"`
	EndsAt           *time.Time        `json:"ends_at,omitempty"`
	LegacyBaseline   bool              `json:"legacy_baseline,omitempty"`
}

// EffectiveTime returns ModifiedAt when set, else ChangedAt.
func (r SubscriptionRecord) EffectiveTime() time.Time {
	if r.ModifiedAt != nil && !r.ModifiedAt.IsZero() {
		return r.ModifiedAt.UTC()
	}
	return r.ChangedAt.UTC()
}

// SubscriptionTransition describes an incoming candidate subscription transition.
type SubscriptionTransition struct {
	TargetState      SubscriptionState
	Kind             EventKind
	OccurredAt       time.Time
	ModifiedAt       *time.Time
	EventID          string
	EventType        string
	CurrentPeriodEnd *time.Time
	EndsAt           *time.Time
}

// EffectiveTime returns ModifiedAt when set, else OccurredAt.
func (t SubscriptionTransition) EffectiveTime() time.Time {
	if t.ModifiedAt != nil && !t.ModifiedAt.IsZero() {
		return t.ModifiedAt.UTC()
	}
	return t.OccurredAt.UTC()
}

// StateMachinePolicy tunes optional monotonic transition edge cases.
type StateMachinePolicy struct {
	// AllowResumeFromCanceled permits an explicit strictly-newer KindSubscriptionResumed
	// event to transition StateCanceled back to StateActive (useful if an upstream provider
	// models scheduled cancellations as "canceled" before "uncanceled").
	// StateExpired and StateRevoked ALWAYS remain permanently terminal.
	AllowResumeFromCanceled bool
}

// TransitionFromEvent maps a NormalizedEvent to a SubscriptionTransition when applicable.
// Returns nil for non-subscription events (e.g. one-time purchases, refunds, disputes).
func TransitionFromEvent(ev *NormalizedEvent) *SubscriptionTransition {
	if ev == nil || strings.TrimSpace(ev.SubscriptionID) == "" {
		return nil
	}

	var target SubscriptionState
	switch ev.Kind {
	case KindSubscriptionCreated:
		if parsed, ok := ParseSubscriptionState(ev.Status); ok {
			target = parsed
		} else {
			target = StateActive
		}
	case KindRenewal:
		// Successful renewal transitions past_due/trialing/incomplete back to active
		// and advances CurrentPeriodEnd.
		target = StateActive
	case KindSubscriptionUpdated:
		if ev.CancelAtPeriodEnd {
			target = StateCancelScheduled
		} else if parsed, ok := ParseSubscriptionState(ev.Status); ok {
			target = parsed
		} else {
			target = StateActive
		}
	case KindSubscriptionCancelScheduled:
		target = StateCancelScheduled
	case KindSubscriptionPaused:
		target = StatePaused
	case KindSubscriptionResumed:
		target = StateActive
	case KindSubscriptionCanceled:
		target = StateCanceled
	case KindSubscriptionExpired:
		if strings.EqualFold(ev.Status, "revoked") {
			target = StateRevoked
		} else {
			target = StateExpired
		}
	default:
		return nil
	}

	return &SubscriptionTransition{
		TargetState:      target,
		Kind:             ev.Kind,
		OccurredAt:       ev.OccurredAt.UTC(),
		ModifiedAt:       ev.ModifiedAt,
		EventID:          ev.EventID,
		EventType:        ev.EventType,
		CurrentPeriodEnd: ev.CurrentPeriodEnd,
		EndsAt:           ev.EndsAt,
	}
}

// CompareCursors compares two subscription state records by effective timestamp,
// state precedence rank, OccurredAt, and EventID.
// Returns >0 if left is newer/higher precedence than right, <0 if older, 0 if equal.
func CompareCursors(left, right SubscriptionRecord) int {
	if right.LegacyBaseline && left.Restriction > right.Restriction {
		return 1
	}
	leftAt := left.EffectiveTime()
	rightAt := right.EffectiveTime()
	if !leftAt.Equal(rightAt) {
		if leftAt.After(rightAt) {
			return 1
		}
		return -1
	}
	if left.Rank != right.Rank {
		if left.Rank > right.Rank {
			return 1
		}
		return -1
	}
	if !left.ChangedAt.Equal(right.ChangedAt) {
		if left.ChangedAt.After(right.ChangedAt) {
			return 1
		}
		return -1
	}
	return strings.Compare(left.EventID, right.EventID)
}

// ApplySubscriptionTransition enforces the monotonic subscription state machine.
// It returns (nextRecord, applied, reason):
//   - Prevents stale out-of-order timestamps from regressing newer states.
//   - Breaks same-timestamp ties using state precedence rank (e.g. canceled/revoked > active).
//   - Prevents terminal states (expired, revoked, and canceled by default) from resurrecting.
//   - Prevents active/past_due/paused states from regressing backward to incomplete or trialing.
//   - Cleanly supports active <-> past_due, active <-> paused (resumed), active <-> cancel_scheduled (resumed).
func ApplySubscriptionTransition(
	current *SubscriptionRecord,
	tr SubscriptionTransition,
	policies ...StateMachinePolicy,
) (SubscriptionRecord, bool, string) {
	var policy StateMachinePolicy
	if len(policies) > 0 {
		policy = policies[0]
	}

	incomingRank := StateRank(tr.TargetState)
	incomingRestriction := RestrictionLevel(tr.TargetState)
	incomingEff := tr.EffectiveTime()

	candidate := SubscriptionRecord{
		State:            tr.TargetState,
		ChangedAt:        tr.OccurredAt.UTC(),
		ModifiedAt:       tr.ModifiedAt,
		EventID:          tr.EventID,
		EventType:        tr.EventType,
		Rank:             incomingRank,
		Restriction:      incomingRestriction,
		CurrentPeriodEnd: tr.CurrentPeriodEnd,
		EndsAt:           tr.EndsAt,
	}

	if current == nil {
		if candidate.ChangedAt.IsZero() && candidate.ModifiedAt != nil {
			candidate.ChangedAt = candidate.ModifiedAt.UTC()
		}
		return candidate, true, "initialized"
	}

	candidate.Provider = current.Provider
	candidate.SubscriptionID = current.SubscriptionID
	if candidate.CurrentPeriodEnd == nil {
		candidate.CurrentPeriodEnd = current.CurrentPeriodEnd
	} else if current.CurrentPeriodEnd != nil && current.CurrentPeriodEnd.After(*candidate.CurrentPeriodEnd) {
		// Never shrink current period end on out-of-order updates.
		candidate.CurrentPeriodEnd = current.CurrentPeriodEnd
	}
	if candidate.State == StateActive || candidate.State == StateTrialing {
		candidate.EndsAt = nil
	} else if candidate.EndsAt == nil {
		candidate.EndsAt = current.EndsAt
	}

	curRank := current.Rank
	if curRank == 0 {
		curRank = StateRank(current.State)
	}
	curRestriction := current.Restriction
	if curRestriction == 0 {
		curRestriction = RestrictionLevel(current.State)
	}
	curEff := current.EffectiveTime()

	// 1. Strictly terminal states (expired, revoked) can never go backward.
	// Only an upgrade to an even stricter terminal rank (expired -> revoked) is allowed.
	if IsStrictlyTerminalState(current.State) {
		if IsStrictlyTerminalState(tr.TargetState) && incomingRank > curRank {
			return candidate, true, "terminal_upgraded"
		}
		return *current, false, "ignored_terminal_state"
	}

	// 2. Canceled state is terminal unless escalating to expired/revoked OR
	// explicitly resumed with policy.AllowResumeFromCanceled and a strictly newer timestamp.
	if current.State == StateCanceled {
		if IsStrictlyTerminalState(tr.TargetState) {
			return candidate, true, "terminal_upgraded"
		}
		if policy.AllowResumeFromCanceled && tr.Kind == KindSubscriptionResumed && !incomingEff.IsZero() && incomingEff.After(curEff) {
			return candidate, true, "resumed_from_canceled"
		}
		return *current, false, "ignored_terminal_canceled"
	}

	// 3. Strictly terminal incoming transitions (expired, revoked) ALWAYS apply,
	// even if provider clocks skew slightly behind local timestamps.
	if IsStrictlyTerminalState(tr.TargetState) {
		return candidate, true, "transitioned_terminal"
	}

	// 4. Legacy baseline override: more restrictive provider state wins even with older clock.
	if current.LegacyBaseline && incomingRestriction > curRestriction {
		return candidate, true, "overrode_legacy_baseline"
	}

	// 5. Monotonic timestamp comparison.
	if !incomingEff.IsZero() && !curEff.IsZero() {
		if incomingEff.Before(curEff) {
			return *current, false, "ignored_stale_timestamp"
		}
		if incomingEff.Equal(curEff) {
			if incomingRank < curRank {
				return *current, false, "ignored_lower_rank_same_timestamp"
			}
			if incomingRank == curRank && tr.TargetState == current.State {
				// Allow period extension or newer event ID at same timestamp & state.
				if candidate.CurrentPeriodEnd != nil && (current.CurrentPeriodEnd == nil || candidate.CurrentPeriodEnd.After(*current.CurrentPeriodEnd)) {
					return candidate, true, "period_extended"
				}
				return *current, false, "ignored_same_state_same_timestamp"
			}
		}
	}

	// 6. Prevent backward regression into pre-activation states (incomplete / trialing)
	// once a subscription has already reached active or beyond.
	if curRank >= StateRank(StateActive) && (tr.TargetState == StateIncomplete || tr.TargetState == StateTrialing) {
		return *current, false, "ignored_pre_activation_regression"
	}

	// 7. Legitimate active-lifecycle transitions:
	// - incomplete -> trialing -> active
	// - active <-> past_due (payment failure / recovery renewal)
	// - active <-> paused (pause / resume)
	// - active <-> cancel_scheduled (schedule cancel / resume)
	// - any -> canceled
	if tr.TargetState == StateActive && (current.State == StateCancelScheduled || current.State == StatePaused) {
		// Require explicit resume or update with CancelAtPeriodEnd=false to leave paused/cancel_scheduled.
		if tr.Kind == KindSubscriptionCreated {
			return *current, false, "ignored_created_over_later_state"
		}
	}

	return candidate, true, "transitioned"
}
