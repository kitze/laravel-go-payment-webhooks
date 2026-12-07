package paymentwebhooks

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"time"

	laravel "go.laravel.com"
	"go.laravel.com/config"
	"go.laravel.com/routing"
	"go.laravel.com/web"
)

// DefaultWebhookPathPrefix is the default Laravel route prefix when MountRoutes is enabled.
const DefaultWebhookPathPrefix = "/webhooks/payments"

// Config configures the Laravel for Go payment webhooks package.
type Config struct {
	Disabled                bool
	Store                   EventLogStore
	Handler                 EventHandler
	Verifiers               map[Provider]Verifier
	StateMachinePolicy      StateMachinePolicy
	TombstoneWindow         time.Duration
	DisableTombstoneWindow  bool
	RecordDisputeTombstones bool
	ForwardIgnoredToHandler bool
	MaxBodyBytes            int64
	Now                     func() time.Time

	// MountRoutes automatically mounts POST <WebhookPathPrefix>/{provider}
	// when true (or when MountProviders is non-empty).
	MountRoutes       bool
	WebhookPathPrefix string
	// MountProviders optionally limits auto-mounted routes to specific providers
	// (e.g. []Provider{ProviderStripe, ProviderPolar}). When empty and MountRoutes
	// is true, mounts a wildcard POST <WebhookPathPrefix>/{provider} route.
	MountProviders []Provider
}

// NormalizedPathPrefix validates and normalizes WebhookPathPrefix.
func (c Config) NormalizedPathPrefix() (string, error) {
	p := strings.TrimSpace(c.WebhookPathPrefix)
	if p == "" {
		p = DefaultWebhookPathPrefix
	}
	if !strings.HasPrefix(p, "/") || strings.Contains(p, "//") || len(p) < 2 {
		return "", fmt.Errorf("paymentwebhooks: invalid webhook path prefix %q", p)
	}
	return strings.TrimRight(p, "/"), nil
}

// Package is the Laravel for Go package wrapper for multi-provider payment webhooks.
type Package struct {
	configure []func(*Config)
	cfg       Config
	processor *Processor
}

// New creates a new payment webhooks Laravel for Go package.
func New(configure ...func(*Config)) *Package {
	return &Package{configure: configure}
}

// Register installs the payment webhooks package and Processor into a Laravel app.
func (p *Package) Register(app *laravel.Registrar) error {
	env := app.Env()
	disabled := false
	if raw := strings.TrimSpace(env.String("PAYMENT_WEBHOOKS_ENABLED", "")); raw != "" {
		disabled = !env.Bool("PAYMENT_WEBHOOKS_ENABLED", true)
	}
	tombHours := env.Int("PAYMENT_WEBHOOKS_TOMBSTONE_HOURS", int(DefaultTombstoneWindow/time.Hour))

	cfg := Config{
		Disabled:                disabled,
		WebhookPathPrefix:       env.String("PAYMENT_WEBHOOKS_PATH_PREFIX", DefaultWebhookPathPrefix),
		TombstoneWindow:         time.Duration(tombHours) * time.Hour,
		RecordDisputeTombstones: env.Bool("PAYMENT_WEBHOOKS_DISPUTE_TOMBSTONES", false),
	}

	for _, fn := range p.configure {
		if fn != nil {
			fn(&cfg)
		}
	}

	prefix, err := cfg.NormalizedPathPrefix()
	if err != nil {
		return err
	}

	p.cfg = cfg
	p.processor = NewProcessor(ProcessorConfig{
		Store:                   cfg.Store,
		Handler:                 cfg.Handler,
		Verifiers:               cfg.Verifiers,
		StateMachinePolicy:      cfg.StateMachinePolicy,
		TombstoneWindow:         cfg.TombstoneWindow,
		DisableTombstoneWindow:  cfg.DisableTombstoneWindow,
		RecordDisputeTombstones: cfg.RecordDisputeTombstones,
		ForwardIgnoredToHandler: cfg.ForwardIgnoredToHandler,
		MaxBodyBytes:            cfg.MaxBodyBytes,
		Now:                     cfg.Now,
	})

	app.Services(p)
	app.Services(p.processor)

	if cfg.MountRoutes || len(cfg.MountProviders) > 0 {
		app.Bare(func(route *routing.Router, _ *config.Config) {
			if len(cfg.MountProviders) > 0 {
				for _, prov := range cfg.MountProviders {
					prov := prov
					route.Post(prefix+"/"+string(prov), p.WebHandler(prov)).
						Name("paymentwebhooks." + string(prov))
				}
				return
			}
			route.Post(prefix+"/{provider}", func(r *web.Request) *web.Response {
				if p.cfg.Disabled {
					return web.JSON(map[string]any{"received": false, "error": ErrWebhookDisabled.Error()}).
						WithStatus(http.StatusNotFound)
				}
				prov, err := ParseProvider(r.PathValue("provider"))
				if err != nil {
					return web.JSON(map[string]any{"received": false, "error": err.Error()}).
						WithStatus(http.StatusNotFound)
				}
				return p.processor.WebHandler(prov)(r)
			}).Name("paymentwebhooks.dispatch")
		})
	}

	return nil
}

// From returns the registered *Package from ctx.
func From(ctx context.Context) *Package {
	return laravel.ServicesOf[*Package](ctx)
}

// ProcessorFrom returns the registered *Processor from ctx.
func ProcessorFrom(ctx context.Context) *Processor {
	return laravel.ServicesOf[*Processor](ctx)
}

// Processor returns the underlying webhook Processor.
func (p *Package) Processor() *Processor { return p.processor }

// Config returns the active package configuration snapshot.
func (p *Package) Config() Config { return p.cfg }

// WebHandler returns a Laravel web.Handler for provider, respecting Config.Disabled.
func (p *Package) WebHandler(provider Provider) web.Handler {
	inner := p.processor.WebHandler(provider)
	return func(r *web.Request) *web.Response {
		if p.cfg.Disabled {
			return web.JSON(map[string]any{"received": false, "error": ErrWebhookDisabled.Error()}).
				WithStatus(http.StatusNotFound)
		}
		return inner(r)
	}
}
