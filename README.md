# laravel-go-payment-webhooks

[![Go Reference](https://pkg.go.dev/badge/github.com/kitze/laravel-go-payment-webhooks.svg)](https://pkg.go.dev/github.com/kitze/laravel-go-payment-webhooks)
[![Go](https://img.shields.io/badge/Go-1.27+-00ADD8?logo=go&logoColor=white)](https://go.dev)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

Multi-provider payment webhook normalizer (**Polar**, **Stripe**, **LemonSqueezy**, **Paddle Classic & Billing**), transactional idempotency event log (in-memory & PostgreSQL `pg_advisory_xact_lock`), refund tombstones, and a monotonic subscription state machine for [Laravel for Go (`go.laravel.com`)](https://go.laravel.com).

## Installation

```bash
go get github.com/kitze/laravel-go-payment-webhooks
```

## Key Features

- **4-Provider Event Normalizer**: Converts raw webhooks from **Polar**, **Stripe**, **LemonSqueezy**, **Paddle Classic** (`application/x-www-form-urlencoded` or JSON), and **Paddle Billing v2** into a single canonical `*paymentwebhooks.NormalizedEvent`.
- **Atomic Idempotency (`EventLogStore`)**: Deduplicates replays, rejects conflicting event-ID/payload collisions (`ErrEventCollision`), guards concurrent in-flight deliveries (`ErrEventInProgress`), and safely unlocks failed or panicking deliveries for provider retry.
- **In-Memory & PostgreSQL (`pgx/v5`) Stores**: Thread-safe `MemoryStore` for tests/single-node apps and `PostgresStore` with scoped `pg_advisory_xact_lock(hashtext($1), hashtext($2))` per event/order/subscription plus an idempotent `SchemaSQL()` / `EnsureSchema(ctx)` DDL helper.
- **Refund Tombstones**: Records full and partial refunds across an order's primary ID and all cross-referenced payment IDs (`PaymentRefs`, e.g. `ch_...`, `pi_...`, `cs_...`, `in_...`) so late or out-of-order purchase webhooks never resurrect revoked access. Automatically promotes cumulative partial refunds to full tombstones.
- **Monotonic Subscription State Machine**: Prevents stale or out-of-order webhooks from regressing newer or terminal states (`canceled`, `expired`, `revoked`), handles `past_due`, `paused`, `cancel_scheduled`, and `resumed` transitions cleanly using effective timestamps + state precedence rank, and prevents `CurrentPeriodEnd` shrinkage.
- **Laravel for Go Integration**: Drop-in `paymentwebhooks.New(...)` package with `From(ctx)`, `ProcessorFrom(ctx)`, pluggable per-provider signature `Verifier` hooks, and auto-mounted `web.Handler` / `http.Handler` routes.

## Quick Start

```go
package bootstrap

import (
	"context"
	"log/slog"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	paymentwebhooks "github.com/kitze/laravel-go-payment-webhooks"
	"github.com/kitze/laravel-go-stripe"
	laravel "go.laravel.com"
)

func Options(pool *pgxpool.Pool, stripeSecret string) laravel.Options {
	store := paymentwebhooks.NewPostgresStore(pool)

	return laravel.Options{
		Packages: []laravel.Package{
			paymentwebhooks.New(func(cfg *paymentwebhooks.Config) {
				cfg.Store = store
				cfg.MountRoutes = true // mounts POST /webhooks/payments/{provider}
				cfg.Verifiers = map[paymentwebhooks.Provider]paymentwebhooks.Verifier{
					paymentwebhooks.ProviderStripe: func(_ context.Context, h http.Header, body []byte) error {
						_, err := stripe.VerifySignature(body, h.Get(stripe.SignatureHeader), stripeSecret, time.Now().UTC(), stripe.DefaultWebhookTolerance)
						return err
					},
				}
				cfg.Handler = func(ctx context.Context, ev *paymentwebhooks.NormalizedEvent, info paymentwebhooks.ProcessInfo) error {
					switch ev.Kind {
					case paymentwebhooks.KindPurchase, paymentwebhooks.KindSubscriptionCreated:
						slog.Info("grant access", "provider", ev.Provider, "order", ev.OrderID, "email", ev.CustomerEmail)
					case paymentwebhooks.KindRefund:
						slog.Info("revoke access", "provider", ev.Provider, "order", ev.OrderID, "full", info.Tombstone.Full)
					case paymentwebhooks.KindSubscriptionCanceled, paymentwebhooks.KindSubscriptionExpired:
						slog.Info("end subscription", "sub", ev.SubscriptionID, "state", info.Subscription.State)
					}
					return nil
				}
			}),
		},
	}
}
```

### PostgreSQL Schema Setup

```go
store := paymentwebhooks.NewPostgresStore(pool, paymentwebhooks.WithLockNamespace("myapp"))
if err := store.EnsureSchema(ctx); err != nil {
	return err
}

// Or inspect / embed the idempotent DDL in your migrations:
sql := store.SchemaSQL()
```

### Scoped Transactional Advisory Locks

Run your own domain SQL inside the same `pg_advisory_xact_lock`-protected transaction:

```go
err := store.WithScopedTx(ctx, []paymentwebhooks.LockScope{
	{Namespace: "subscription", Key: "stripe:" + ev.SubscriptionID},
}, func(tx pgx.Tx) error {
	// Update entitlements atomically with zero concurrent webhook races.
	return nil
})
```

### Standalone Monotonic Subscription State Machine

```go
next, applied, reason := paymentwebhooks.ApplySubscriptionTransition(current, paymentwebhooks.SubscriptionTransition{
	TargetState: paymentwebhooks.StateActive,
	Kind:        paymentwebhooks.KindSubscriptionResumed,
	OccurredAt:  eventTime,
	EventID:     ev.EventID,
})
```

## API Overview

- **Normalization**: `Normalize`, `NormalizePolar`, `NormalizeStripe`, `NormalizeLemonSqueezy`, `NormalizePaddle`, `NormalizePaddleClassic`, `NormalizePaddleClassicBody`, `NormalizePaddleBilling`, `NormalizedEvent`, `Provider`, `EventKind`
- **Idempotency & Storage**: `EventLogStore`, `WebhookEventLog`, `AcquireResult`, `RefundTombstone`, `PartialRefundRecord`, `MemoryStore`, `NewMemoryStore`, `PostgresStore`, `NewPostgresStore`, `(*PostgresStore).SchemaSQL`, `(*PostgresStore).EnsureSchema`, `(*PostgresStore).WithScopedTx`, `LockEventTx`, `LockOrderTx`, `LockSubscriptionTx`
- **Subscription State Machine**: `SubscriptionState`, `SubscriptionRecord`, `SubscriptionTransition`, `StateMachinePolicy`, `TransitionFromEvent`, `ApplySubscriptionTransition`, `CompareCursors`, `StateRank`, `IsTerminalState`
- **Orchestrator & Laravel Package**: `Processor`, `NewProcessor`, `ProcessRaw`, `ProcessEvent`, `(*Processor).HTTPHandler`, `(*Processor).WebHandler`, `New`, `(*Package).Register`, `From`, `ProcessorFrom`

## Verification

```bash
gofmt -l .
go mod tidy
go vet ./...
go test -count=1 -race -v ./...
```

To run the optional live PostgreSQL integration test:

```bash
TEST_DATABASE_URL="postgres://user:pass@localhost:5432/testdb" go test -count=1 -race -v ./...
```

## License

MIT — see [LICENSE](LICENSE).
