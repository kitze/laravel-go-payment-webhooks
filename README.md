<!-- readme-sync:repo:start -->
# laravel\-go\-payment\-webhooks

Multi\-provider payment webhook normalizer \(Polar, Stripe, LemonSqueezy, Paddle\), idempotency store \(in\-memory &amp; Postgres pg\_advisory\_xact\_lock\), refund tombstones, and monotonic subscription state machine for Laravel for Go\.
<!-- readme-sync:repo:end -->

<!-- readme-sync:header:start -->
<p>
  <a href="https://kitze.io/?ref=kitze%2Flaravel-go-payment-webhooks"><img src="https://unavatar.io/x/thekitze" align="left" hspace="12" width="64" height="64" alt="Kitze"></a>
  <strong>Made by <a href="https://kitze.io/?ref=kitze%2Flaravel-go-payment-webhooks">Kitze</a></strong><br>
  <a href="https://kitze.io/?ref=kitze%2Flaravel-go-payment-webhooks">kitze.io</a> · <a href="https://x.com/thekitze?ref=kitze%2Flaravel-go-payment-webhooks">X</a> · <a href="https://youtube.com/kitze?ref=kitze%2Flaravel-go-payment-webhooks">YouTube</a>
</p>
<br clear="all">


<h3>More projects by Kitze</h3>
<table>
  <tr>
    <td width="33%" valign="top">
      <a href="https://pwn.watch/?ref=kitze%2Flaravel-go-payment-webhooks"><img src="https://media.gifs.so/projects/kitze/pwn-watch.png" width="48" height="48" alt="pwn.watch logo"></a><br>
      <strong><a href="https://pwn.watch/?ref=kitze%2Flaravel-go-payment-webhooks">pwn.watch</a></strong><br>
      Live security incidents: CVEs, patch status, fixed versions and advisories.
    </td>
    <td width="33%" valign="top">
      <a href="https://flavors.design/?ref=kitze%2Flaravel-go-payment-webhooks"><img src="https://media.gifs.so/projects/kitze/flavors.png" width="48" height="48" alt="flavors.design logo"></a><br>
      <strong><a href="https://flavors.design/?ref=kitze%2Flaravel-go-payment-webhooks">flavors.design</a></strong><br>
      Copy-pasteable design flavors. Pick a vibe, hand the markdown to your agent.
    </td>
    <td width="33%" valign="top">
      <a href="https://gifs.so/?ref=kitze%2Flaravel-go-payment-webhooks"><img src="https://media.gifs.so/projects/kitze/gifs-so.png" width="48" height="48" alt="gifs.so logo"></a><br>
      <strong><a href="https://gifs.so/?ref=kitze%2Flaravel-go-payment-webhooks">gifs.so</a></strong><br>
      Search, copy, and download reaction GIFs.
    </td>
  </tr>
  <tr>
    <td width="33%" valign="top">
      <a href="https://shipper.so/?ref=kitze%2Flaravel-go-payment-webhooks"><img src="https://media.gifs.so/projects/kitze/shipper.png" width="48" height="48" alt="Shipper logo"></a><br>
      <strong><a href="https://shipper.so/?ref=kitze%2Flaravel-go-payment-webhooks">Shipper</a></strong><br>
      Changelog, roadmap, feature requests and tasks for every product you ship.
    </td>
    <td width="33%" valign="top">
      <a href="https://kanso.so/?ref=kitze%2Flaravel-go-payment-webhooks"><img src="https://media.gifs.so/projects/kitze/kanso.png" width="48" height="48" alt="Kanso logo"></a><br>
      <strong><a href="https://kanso.so/?ref=kitze%2Flaravel-go-payment-webhooks">Kanso</a></strong><br>
      One keyboard-first app for your todos, habits, routines, planner and saved stuff.
    </td>
    <td width="33%" valign="top">
      <a href="https://healthmaxx.app/?ref=kitze%2Flaravel-go-payment-webhooks"><img src="https://media.gifs.so/projects/kitze/healthmaxx.png" width="48" height="48" alt="HealthMaxx logo"></a><br>
      <strong><a href="https://healthmaxx.app/?ref=kitze%2Flaravel-go-payment-webhooks">HealthMaxx</a></strong><br>
      One health log for everything you track: by hand, from wearables, or through your AI.
    </td>
  </tr>
  <tr>
    <td width="33%" valign="top">
      <a href="https://zerotoshipped.com/?ref=kitze%2Flaravel-go-payment-webhooks"><img src="https://media.gifs.so/projects/kitze/zero-to-shipped.png" width="48" height="48" alt="Zero To Shipped logo"></a><br>
      <strong><a href="https://zerotoshipped.com/?ref=kitze%2Flaravel-go-payment-webhooks">Zero To Shipped</a></strong><br>
      A full-stack starter kit for web and mobile apps.
    </td>
    <td width="33%" valign="top">
      <a href="https://sotto.to/?ref=kitze%2Flaravel-go-payment-webhooks"><img src="https://media.gifs.so/projects/kitze/sotto.png" width="48" height="48" alt="Sotto logo"></a><br>
      <strong><a href="https://sotto.to/?ref=kitze%2Flaravel-go-payment-webhooks">Sotto</a></strong><br>
      Voice-to-text for macOS. Local AI, one-time purchase.
    </td>
    <td width="33%" valign="top">
      <a href="https://tinkerer.club/?ref=kitze%2Flaravel-go-payment-webhooks"><img src="https://media.gifs.so/projects/kitze/tinkerer-club.png" width="48" height="48" alt="Tinkerer Club logo"></a><br>
      <strong><a href="https://tinkerer.club/?ref=kitze%2Flaravel-go-payment-webhooks">Tinkerer Club</a></strong><br>
      A private community for builders, self-hosters, and AI tinkerers.
    </td>
  </tr>
  <tr>
    <td width="33%" valign="top">
      <a href="https://sizzy.co/?ref=kitze%2Flaravel-go-payment-webhooks"><img src="https://media.gifs.so/projects/kitze/sizzy.png" width="48" height="48" alt="Sizzy logo"></a><br>
      <strong><a href="https://sizzy.co/?ref=kitze%2Flaravel-go-payment-webhooks">Sizzy</a></strong><br>
      The browser for web developers.
    </td>
    <td width="33%" valign="top">
      <a href="https://supermac.io/?ref=kitze%2Flaravel-go-payment-webhooks"><img src="https://media.gifs.so/projects/kitze/supermac.png" width="48" height="48" alt="Supermac logo"></a><br>
      <strong><a href="https://supermac.io/?ref=kitze%2Flaravel-go-payment-webhooks">Supermac</a></strong><br>
      A macOS command center for everyday workflows.
    </td>
    <td width="33%" valign="top">
      <a href="https://dmx.to/?ref=kitze%2Flaravel-go-payment-webhooks"><img src="https://media.gifs.so/projects/kitze/dmx.png" width="48" height="48" alt="DMX logo"></a><br>
      <strong><a href="https://dmx.to/?ref=kitze%2Flaravel-go-payment-webhooks">DMX</a></strong><br>
      A focused desktop client for X.
    </td>
  </tr>
</table>

<h3>Support this project</h3>
<p>
  <a href="https://buymeacoffee.com/kitze?ref=kitze%2Flaravel-go-payment-webhooks"><img src="https://cdn.buymeacoffee.com/buttons/v2/default-yellow.png" width="143" height="40" alt="Buy me a coffee"></a>
  &nbsp;
  <a href="https://github.com/sponsors/kitze?ref=kitze%2Flaravel-go-payment-webhooks"><img src="https://img.shields.io/badge/GitHub_Sponsors-EA4AAA?style=for-the-badge&amp;logo=githubsponsors&amp;logoColor=white" width="246" height="40" alt="Sponsor on GitHub"></a>
</p>

<h3>Sponsors</h3>
<table>
  <tr>
    <td width="33%" valign="top">
      <a href="https://postiz.com?ref=kitze%2Flaravel-go-payment-webhooks&amp;utm_medium=sponsor&amp;utm_source=kitze.io"><img src="https://media.gifs.so/sponsors/50b4a915f9c47b5328b97281/b08730d86b240100fd72d42b828923856d14d82d50eb5698b99cf8e2ca125288.webp" width="40" alt="Postiz logo"></a><br>
      <strong><a href="https://postiz.com?ref=kitze%2Flaravel-go-payment-webhooks&amp;utm_medium=sponsor&amp;utm_source=kitze.io">Postiz</a></strong><br>
      Agentic social scheduler for GIFs!
    </td>
    <td width="33%" valign="top">
      <a href="https://screenshotone.com?ref=kitze%2Flaravel-go-payment-webhooks&amp;utm_medium=sponsor&amp;utm_source=kitze.io"><img src="https://screenshotone.com/logo.png" width="40" alt="ScreenshotOne logo"></a><br>
      <strong><a href="https://screenshotone.com?ref=kitze%2Flaravel-go-payment-webhooks&amp;utm_medium=sponsor&amp;utm_source=kitze.io">ScreenshotOne</a></strong><br>
      The best screenshot API for developers and agents
    </td>
    <td width="33%" valign="top">
      <a href="https://www.ether.fi/ai-connector?ref=kitze%2Flaravel-go-payment-webhooks&amp;utm_campaign=ai_connector&amp;utm_content=sponsor_slot&amp;utm_medium=sponsorship&amp;utm_source=kitze"><img src="https://media.gifs.so/sponsors/kitze-io/etherfi.png" width="40" alt="ether.fi logo"></a><br>
      <strong><a href="https://www.ether.fi/ai-connector?ref=kitze%2Flaravel-go-payment-webhooks&amp;utm_campaign=ai_connector&amp;utm_content=sponsor_slot&amp;utm_medium=sponsorship&amp;utm_source=kitze">ether.fi</a></strong><br>
      a neobank with a built in ai-connector, build your own frontend to your finance with claude, chatgpt or your LLM of choice! Feedback always welcome!
    </td>
  </tr>
  <tr>
    <td width="33%" valign="top">
      <a href="https://openprose.ai?ref=kitze%2Flaravel-go-payment-webhooks&amp;utm_medium=sponsor&amp;utm_source=kitze.io"><img src="https://media.gifs.so/sponsors/kitze-io/openprose.png" width="40" alt="OpenProse logo"></a><br>
      <strong><a href="https://openprose.ai?ref=kitze%2Flaravel-go-payment-webhooks&amp;utm_medium=sponsor&amp;utm_source=kitze.io">OpenProse</a></strong><br>
      Reliable, event-driven multiagent workflows — in Markdown.
    </td>
    <td width="33%" valign="top">
      <a href="https://opentweet.io?ref=kitze%2Flaravel-go-payment-webhooks&amp;utm_medium=sponsor&amp;utm_source=kitze.io"><img src="https://media.gifs.so/sponsors/kitze-io/opentweet.png" width="40" alt="OpenTweet logo"></a><br>
      <strong><a href="https://opentweet.io?ref=kitze%2Flaravel-go-payment-webhooks&amp;utm_medium=sponsor&amp;utm_source=kitze.io">OpenTweet</a></strong><br>
      Agentic X (Twitter) autopilot.
    </td>
    <td width="33%" valign="top">
      <a href="https://appsumo.com/?ref=kitze%2Flaravel-go-payment-webhooks&amp;utm_medium=sponsor&amp;utm_source=kitze.io"><img src="https://media.gifs.so/sponsors/kitze-io/appsumo.png" width="40" alt="AppSumo logo"></a><br>
      <strong><a href="https://appsumo.com/?ref=kitze%2Flaravel-go-payment-webhooks&amp;utm_medium=sponsor&amp;utm_source=kitze.io">AppSumo</a></strong><br>
      1M+ entrepreneurs use AppSumo to find the best deals on software for their business. One-time payments, lifetime access.
    </td>
  </tr>
  <tr>
    <td width="33%" valign="top">
      <a href="https://teamspartan.io/?ref=kitze%2Flaravel-go-payment-webhooks&amp;utm_medium=sponsor&amp;utm_source=kitze.io"><img src="https://media.gifs.so/sponsors/kitze-io/team-spartan.png" width="40" alt="Team Spartan by CONFLICT logo"></a><br>
      <strong><a href="https://teamspartan.io/?ref=kitze%2Flaravel-go-payment-webhooks&amp;utm_medium=sponsor&amp;utm_source=kitze.io">Team Spartan by CONFLICT</a></strong><br>
      Know what matters. Get it fixed. Experience spans high-traffic consumer platforms, cloud infrastructure, and security — built under real operational pressure.
    </td>
    <td width="33%" valign="top">
      <a href="https://www.strix.ai/?ref=kitze%2Flaravel-go-payment-webhooks&amp;utm_medium=sponsor&amp;utm_source=kitze.io"><img src="https://media.gifs.so/sponsors/kitze-io/strix.png" width="40" alt="Strix logo"></a><br>
      <strong><a href="https://www.strix.ai/?ref=kitze%2Flaravel-go-payment-webhooks&amp;utm_medium=sponsor&amp;utm_source=kitze.io">Strix</a></strong><br>
      Hack yourself before the bad guys do. Open source (70k+ stars on Github)
    </td>
    <td width="33%" valign="top">
      <a href="https://maplevc.com/?ref=kitze%2Flaravel-go-payment-webhooks&amp;utm_medium=sponsor&amp;utm_source=kitze.io"><img src="https://media.gifs.so/sponsors/kitze-io/maple-vc.jpg" width="40" alt="Maple VC logo"></a><br>
      <strong><a href="https://maplevc.com/?ref=kitze%2Flaravel-go-payment-webhooks&amp;utm_medium=sponsor&amp;utm_source=kitze.io">Maple VC</a></strong><br>
      We&#39;re 3 operators (digitalocean, uber, shopify) turned investors who write first checks into folks with ambition to build global businesses.
    </td>
  </tr>
  <tr>
    <td width="33%" valign="top">
      <a href="https://www.theinfluencer.ai/?ref=kitze%2Flaravel-go-payment-webhooks&amp;utm_medium=sponsor&amp;utm_source=kitze.io"><img src="https://www.theinfluencer.ai/logos/the-influencer-ai-logo-1024.png" width="40" alt="The Influencer AI logo"></a><br>
      <strong><a href="https://www.theinfluencer.ai/?ref=kitze%2Flaravel-go-payment-webhooks&amp;utm_medium=sponsor&amp;utm_source=kitze.io">The Influencer AI</a></strong><br>
      AI influencer generator: create a realistic influencer from traits or your photos, then make photos, talking videos and UGC ads with the same face every time.
    </td>
    <td width="33%" valign="top">
      <a href="https://pluginboard.ai?ref=kitze%2Flaravel-go-payment-webhooks&amp;utm_medium=sponsor&amp;utm_source=kitze.io"><img src="https://media.gifs.so/sponsors/kitze-io/pluginboard.png" width="40" alt="Pluginboard logo"></a><br>
      <strong><a href="https://pluginboard.ai?ref=kitze%2Flaravel-go-payment-webhooks&amp;utm_medium=sponsor&amp;utm_source=kitze.io">Pluginboard</a></strong><br>
      Find the right plugins for your AI agents. Plugins, skills and step-by-step recipes for Claude, ChatGPT, Grokbot, Muse, Gemini and more.
    </td>
    <td width="33%" valign="top">
      <a href="https://file.cafe/?ref=kitze%2Flaravel-go-payment-webhooks&amp;utm_medium=sponsor&amp;utm_source=kitze.io"><img src="https://file.cafe/brand/icon-512.png" width="40" alt="file.cafe logo"></a><br>
      <strong><a href="https://file.cafe/?ref=kitze%2Flaravel-go-payment-webhooks&amp;utm_medium=sponsor&amp;utm_source=kitze.io">file.cafe</a></strong><br>
      Free, instant file sharing.
    </td>
  </tr>
  <tr>
    <td width="33%" valign="top">
      <a href="https://linkdr.com?ref=kitze%2Flaravel-go-payment-webhooks&amp;utm_medium=sponsor&amp;utm_source=kitze.io"><img src="https://media.gifs.so/sponsors/kitze-io/linkdr.png" width="40" alt="LinkDR logo"></a><br>
      <strong><a href="https://linkdr.com?ref=kitze%2Flaravel-go-payment-webhooks&amp;utm_medium=sponsor&amp;utm_source=kitze.io">LinkDR</a></strong><br>
      Link building that works: real backlinks from hundreds of high-DR sites, done for you or self-serve.
    </td>
    <td width="33%" valign="top">
      <a href="https://synteq.com?ref=kitze%2Flaravel-go-payment-webhooks&amp;utm_medium=sponsor&amp;utm_source=kitze.io"><img src="https://media.gifs.so/sponsors/kitze-io/synteq.png" width="40" alt="Synteq logo"></a><br>
      <strong><a href="https://synteq.com?ref=kitze%2Flaravel-go-payment-webhooks&amp;utm_medium=sponsor&amp;utm_source=kitze.io">Synteq</a></strong><br>
      The cloud, built for developers.
    </td>
    <td width="33%" valign="top">
      <a href="https://kraken.io?ref=kitze%2Flaravel-go-payment-webhooks&amp;utm_medium=sponsor&amp;utm_source=kitze.io"><img src="https://media.gifs.so/sponsors/kitze-io/kraken-io.png" width="40" alt="Kraken.io logo"></a><br>
      <strong><a href="https://kraken.io?ref=kitze%2Flaravel-go-payment-webhooks&amp;utm_medium=sponsor&amp;utm_source=kitze.io">Kraken.io</a></strong><br>
      We optimize your images, to save you bandwidth, make your websites faster, make your customers less frustrated, and reduce your CDN costs.
    </td>
  </tr>
  <tr>
    <td width="33%" valign="top">
      <a href="https://www.canopyapi.co/?ref=kitze%2Flaravel-go-payment-webhooks&amp;utm_medium=sponsor&amp;utm_source=kitze.io"><img src="https://raw.githubusercontent.com/canopy-api/canopy-api-mcp/main/assets/chatgpt/directory-logo-dark.png" width="40" alt="Canopy API logo"></a><br>
      <strong><a href="https://www.canopyapi.co/?ref=kitze%2Flaravel-go-payment-webhooks&amp;utm_medium=sponsor&amp;utm_source=kitze.io">Canopy API</a></strong><br>
      Give AI agents live Amazon product data: search, prices, offers, deals, and sales estimates through one MCP server.
    </td>
    <td width="67%" colspan="2" valign="top">
      <strong><a href="https://www.kitze.io/sponsors?ref=kitze%2Flaravel-go-payment-webhooks">Your product here</a></strong><br>
      Reach developers in every kitze repo.
    </td>
  </tr>
</table>

<br>

<hr>

<br>
<!-- readme-sync:header:end -->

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


<!-- readme-sync:footer:start -->
<hr>
<h3>More projects by Kitze</h3>
<h4>Apps &amp; tools</h4>
<table>
  <tr>
    <td width="33%" valign="top">
      <strong><a href="https://perkz.to/?ref=kitze%2Flaravel-go-payment-webhooks">Perkz</a></strong><br>
      Sell and manage access to private GitHub repositories.
    </td>
    <td width="33%" valign="top">
      <strong><a href="https://justwrite.ink/?ref=kitze%2Flaravel-go-payment-webhooks">JustWrite</a></strong><br>
      Distraction-free writing sprints for macOS, with time or word-count goals.
    </td>
    <td width="33%" valign="top">
      <strong><a href="https://releaseflow.net/?ref=kitze%2Flaravel-go-payment-webhooks">Releaseflow</a></strong><br>
      App updates and downloads.
    </td>
  </tr>
  <tr>
    <td width="100%" colspan="3" valign="top">
      <strong><a href="https://passlock.to/?ref=kitze%2Flaravel-go-payment-webhooks">Passlock</a></strong><br>
      A macOS password manager with time locks and unlock challenges.
    </td>
  </tr>
</table>

<h4>Open source</h4>
<table>
  <tr>
    <td width="33%" valign="top">
      <strong><a href="https://github.com/kitze/skillbox?ref=kitze%2Flaravel-go-payment-webhooks">Skillbox</a></strong><br>
      A self-hosted, versioned skills library for AI agents.
    </td>
    <td width="33%" valign="top">
      <strong><a href="https://github.com/kitze/unclutter?ref=kitze%2Flaravel-go-payment-webhooks">Unclutter</a></strong><br>
      Remove page clutter with AI-powered, reusable browser rules.
    </td>
    <td width="33%" valign="top">
      <strong><a href="https://github.com/kitze/pagegrade?ref=kitze%2Flaravel-go-payment-webhooks">PageGrade</a></strong><br>
      Grade page clarity, writing, and on-page SEO.
    </td>
  </tr>
  <tr>
    <td width="33%" valign="top">
      <strong><a href="https://github.com/kitze/council?ref=kitze%2Flaravel-go-payment-webhooks">Council</a></strong><br>
      Let your coding agents deliberate together before making a plan.
    </td>
    <td width="33%" valign="top">
      <strong><a href="https://github.com/kitze/codexmaxx?ref=kitze%2Flaravel-go-payment-webhooks">CodexMaxx</a></strong><br>
      Manage Codex accounts, usage, and active sessions on macOS.
    </td>
    <td width="33%" valign="top">
      <strong><a href="https://github.com/kitze/react-hanger?ref=kitze%2Flaravel-go-payment-webhooks">React Hanger</a></strong><br>
      A collection of useful React hooks.
    </td>
  </tr>
  <tr>
    <td width="33%" valign="top">
      <strong><a href="https://github.com/kitze/react-genie?ref=kitze%2Flaravel-go-payment-webhooks">React Genie</a></strong><br>
      Animate React elements as they enter the viewport.
    </td>
    <td width="67%" colspan="2" valign="top">
      <strong><a href="https://github.com/kitze/mobx-router?ref=kitze%2Flaravel-go-payment-webhooks">MobX Router</a></strong><br>
      A simple router for MobX and React apps.
    </td>
  </tr>
</table>

<p><a href="https://kitze.io/projects?ref=kitze%2Flaravel-go-payment-webhooks">All projects</a> · <a href="https://github.com/kitze?ref=kitze%2Flaravel-go-payment-webhooks">GitHub</a> · <a href="https://x.com/thekitze?ref=kitze%2Flaravel-go-payment-webhooks">Follow on X</a> · <a href="https://youtube.com/kitze?ref=kitze%2Flaravel-go-payment-webhooks">YouTube</a></p>
<!-- readme-sync:footer:end -->
