package pubsub

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"
)

// Scope identifies the tenant and workspace for topic prefixing.
// Both fields default to "_" when not set, making unscoped messages
// visible but clearly distinguished.
type Scope struct {
	Tenant    string
	Workspace string
}

// BusOption configures a Bus.
type BusOption func(*Bus)

// WithScope sets the tenant and workspace scope for the Bus.
// All published topics are prefixed with "<tenant>.<workspace>.".
func WithScope(tenant, workspace string) BusOption {
	return func(b *Bus) {
		b.scope = Scope{Tenant: tenant, Workspace: workspace}
	}
}

// Bus provides typed messaging on top of a PubSub transport.
// It wraps publish/subscribe operations with envelope serialization,
// topic conventions, and optional multi-tenant scoping.
type Bus struct {
	ps     PubSub
	source string
	scope  Scope
}

// NewBus creates a Bus that uses the given PubSub transport.
// The source string identifies the originating service or component
// in all published envelopes.
func NewBus(ps PubSub, source string, opts ...BusOption) *Bus {
	b := &Bus{
		ps:     ps,
		source: source,
		scope:  Scope{Tenant: "_", Workspace: "_"},
	}
	for _, opt := range opts {
		opt(b)
	}
	return b
}

// PubSub returns the underlying transport.
func (b *Bus) PubSub() PubSub { return b.ps }

// Close closes the underlying PubSub transport.
func (b *Bus) Close(ctx context.Context) error {
	return b.ps.Close(ctx)
}

// --- Change Notifications ---

// ChangeTopic builds a scoped change topic:
// "<tenant>.<workspace>.change.<entity>.<entityID>.<action>".
func (b *Bus) ChangeTopic(entity, entityID, action string) string {
	return fmt.Sprintf("%s.%s.change.%s.%s.%s",
		b.scope.Tenant, b.scope.Workspace, entity, entityID, action)
}

// PublishChange publishes a single change notification.
func (b *Bus) PublishChange(ctx context.Context, c ChangeNotification) error {
	topic := b.ChangeTopic(c.Entity, c.EntityID, c.Action)
	return b.publishEnvelope(ctx, "change", topic, c)
}

// PublishChanges publishes multiple change notifications.
func (b *Bus) PublishChanges(ctx context.Context, changes []ChangeNotification) error {
	for _, c := range changes {
		if err := b.PublishChange(ctx, c); err != nil {
			return err
		}
	}
	return nil
}

// SubscribeChanges subscribes to change notifications matching the given
// topic pattern. The pattern should include scope segments, e.g.
// "acme.*.change.user.>" or use ChangePattern for convenience.
func (b *Bus) SubscribeChanges(ctx context.Context, pattern string, handler func(context.Context, Envelope, ChangeNotification)) (Subscription, error) {
	return b.ps.Subscribe(ctx, pattern, func(data []byte) {
		var env Envelope
		if err := json.Unmarshal(data, &env); err != nil {
			return
		}
		var cn ChangeNotification
		if err := json.Unmarshal(env.Data, &cn); err != nil {
			return
		}
		handler(ctx, env, cn)
	})
}

// SubscribeManyChanges subscribes to multiple change topic patterns,
// routing all matches to a single handler. Returns all subscriptions.
func (b *Bus) SubscribeManyChanges(ctx context.Context, patterns []string, handler func(context.Context, Envelope, ChangeNotification)) ([]Subscription, error) {
	subs := make([]Subscription, 0, len(patterns))
	for _, p := range patterns {
		sub, err := b.SubscribeChanges(ctx, p, handler)
		if err != nil {
			// Unsubscribe already-created subscriptions on failure.
			for _, s := range subs {
				_ = s.Unsubscribe()
			}
			return nil, err
		}
		subs = append(subs, sub)
	}
	return subs, nil
}

// --- Topic Pattern Helpers ---

// ChangePattern builds a scoped wildcard pattern for change subscriptions.
// Use "*" for any segment or ">" as the last segment to match the rest.
// Examples:
//
//	ChangePattern("acme", "*", "user", "*", "updated")
//	ChangePattern("*", "*", "user", ">", "")
func ChangePattern(tenant, workspace, entity, entityID, action string) string {
	if action == "" {
		return fmt.Sprintf("%s.%s.change.%s.%s",
			tenant, workspace, entity, entityID)
	}
	return fmt.Sprintf("%s.%s.change.%s.%s.%s",
		tenant, workspace, entity, entityID, action)
}

// EventPattern builds a scoped wildcard pattern for event subscriptions.
// Examples:
//
//	EventPattern("acme", "*", "order", "placed")
//	EventPattern("*", "*", "order", ">")
func EventPattern(tenant, workspace, domain, name string) string {
	return fmt.Sprintf("%s.%s.event.%s.%s",
		tenant, workspace, domain, name)
}

// --- Internal ---

func (b *Bus) publishEnvelope(ctx context.Context, typ, topic string, payload any) error {
	data, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("pubsub: marshal payload: %w", err)
	}
	env := Envelope{
		ID:     uuid.NewString(),
		Type:   typ,
		Source: b.source,
		Time:   time.Now().UTC(),
		Data:   data,
	}
	raw, err := json.Marshal(env)
	if err != nil {
		return fmt.Errorf("pubsub: marshal envelope: %w", err)
	}
	return b.ps.Publish(ctx, topic, raw)
}
