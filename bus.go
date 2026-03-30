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

// ScopeProvider is implemented by types that carry tenant and workspace
// information, such as identity.Context. This allows the Bus to extract
// scope without importing the identity package directly.
type ScopeProvider interface {
	TenantID() string
	WorkspaceID() string
}

// WithScope sets the tenant and workspace scope for the Bus.
// All published topics are prefixed with "<tenant>.<workspace>.".
func WithScope(tenant, workspace string) BusOption {
	return func(b *Bus) {
		b.scope = Scope{Tenant: tenant, Workspace: workspace}
	}
}

// WithScopeFrom extracts tenant and workspace from a ScopeProvider,
// typically an identity.Context retrieved via identity.FromContext(ctx).
func WithScopeFrom(sp ScopeProvider) BusOption {
	return WithScope(sp.TenantID(), sp.WorkspaceID())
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

// --- Queue Subscribe (Competing Consumers) ---

// QueueSubscribeChanges subscribes to change notifications as part of a
// named consumer group. Only one member of the group receives each message.
func (b *Bus) QueueSubscribeChanges(ctx context.Context, pattern, group string, handler func(context.Context, Envelope, ChangeNotification)) (Subscription, error) {
	return b.ps.QueueSubscribe(ctx, pattern, group, func(data []byte) {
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

// QueueSubscribeEntity subscribes to all changes for an entity type
// as part of a named consumer group within the bus's scope.
func (b *Bus) QueueSubscribeEntity(ctx context.Context, entity, group string, handler func(context.Context, Envelope, ChangeNotification)) (Subscription, error) {
	pattern := fmt.Sprintf("%s.%s.change.%s.>",
		b.scope.Tenant, b.scope.Workspace, entity)
	return b.QueueSubscribeChanges(ctx, pattern, group, handler)
}

// QueueSubscribeEntityID subscribes to all changes for a specific entity
// instance as part of a named consumer group within the bus's scope.
func (b *Bus) QueueSubscribeEntityID(ctx context.Context, entity, entityID, group string, handler func(context.Context, Envelope, ChangeNotification)) (Subscription, error) {
	pattern := fmt.Sprintf("%s.%s.change.%s.%s.*",
		b.scope.Tenant, b.scope.Workspace, entity, entityID)
	return b.QueueSubscribeChanges(ctx, pattern, group, handler)
}

// --- Notify Convenience Methods ---

// NotifyCreated publishes a change notification with ActionCreated.
func (b *Bus) NotifyCreated(ctx context.Context, entity, entityID string) error {
	return b.PublishChange(ctx, ChangeNotification{Entity: entity, EntityID: entityID, Action: ActionCreated})
}

// NotifyUpdated publishes a change notification with ActionUpdated.
func (b *Bus) NotifyUpdated(ctx context.Context, entity, entityID string) error {
	return b.PublishChange(ctx, ChangeNotification{Entity: entity, EntityID: entityID, Action: ActionUpdated})
}

// NotifyDeleted publishes a change notification with ActionDeleted.
func (b *Bus) NotifyDeleted(ctx context.Context, entity, entityID string) error {
	return b.PublishChange(ctx, ChangeNotification{Entity: entity, EntityID: entityID, Action: ActionDeleted})
}

// NotifyArchived publishes a change notification with ActionArchived.
func (b *Bus) NotifyArchived(ctx context.Context, entity, entityID string) error {
	return b.PublishChange(ctx, ChangeNotification{Entity: entity, EntityID: entityID, Action: ActionArchived})
}

// NotifyRestored publishes a change notification with ActionRestored.
func (b *Bus) NotifyRestored(ctx context.Context, entity, entityID string) error {
	return b.PublishChange(ctx, ChangeNotification{Entity: entity, EntityID: entityID, Action: ActionRestored})
}

// NotifyManyCreated publishes change notifications with ActionCreated
// for multiple entity IDs of the same type.
func (b *Bus) NotifyManyCreated(ctx context.Context, entity string, entityIDs []string) error {
	return b.notifyMany(ctx, entity, entityIDs, ActionCreated)
}

// NotifyManyUpdated publishes change notifications with ActionUpdated
// for multiple entity IDs of the same type.
func (b *Bus) NotifyManyUpdated(ctx context.Context, entity string, entityIDs []string) error {
	return b.notifyMany(ctx, entity, entityIDs, ActionUpdated)
}

// NotifyManyDeleted publishes change notifications with ActionDeleted
// for multiple entity IDs of the same type.
func (b *Bus) NotifyManyDeleted(ctx context.Context, entity string, entityIDs []string) error {
	return b.notifyMany(ctx, entity, entityIDs, ActionDeleted)
}

// NotifyManyArchived publishes change notifications with ActionArchived
// for multiple entity IDs of the same type.
func (b *Bus) NotifyManyArchived(ctx context.Context, entity string, entityIDs []string) error {
	return b.notifyMany(ctx, entity, entityIDs, ActionArchived)
}

// NotifyManyRestored publishes change notifications with ActionRestored
// for multiple entity IDs of the same type.
func (b *Bus) NotifyManyRestored(ctx context.Context, entity string, entityIDs []string) error {
	return b.notifyMany(ctx, entity, entityIDs, ActionRestored)
}

func (b *Bus) notifyMany(ctx context.Context, entity string, entityIDs []string, action string) error {
	changes := make([]ChangeNotification, len(entityIDs))
	for i, id := range entityIDs {
		changes[i] = ChangeNotification{Entity: entity, EntityID: id, Action: action}
	}
	return b.PublishChanges(ctx, changes)
}

// --- Subscribe Convenience Methods ---

// SubscribeEntity subscribes to all changes for an entity type within
// the bus's scope. Ideal for list views that need to refresh on any
// mutation (created, updated, deleted, etc.).
// Pattern: <tenant>.<workspace>.change.<entity>.>
func (b *Bus) SubscribeEntity(ctx context.Context, entity string, handler func(context.Context, Envelope, ChangeNotification)) (Subscription, error) {
	pattern := fmt.Sprintf("%s.%s.change.%s.>",
		b.scope.Tenant, b.scope.Workspace, entity)
	return b.SubscribeChanges(ctx, pattern, handler)
}

// SubscribeEntityID subscribes to all changes for a specific entity
// instance within the bus's scope. Ideal for detail views that need
// to refresh when the displayed record is mutated.
// Pattern: <tenant>.<workspace>.change.<entity>.<entityID>.*
func (b *Bus) SubscribeEntityID(ctx context.Context, entity, entityID string, handler func(context.Context, Envelope, ChangeNotification)) (Subscription, error) {
	pattern := fmt.Sprintf("%s.%s.change.%s.%s.*",
		b.scope.Tenant, b.scope.Workspace, entity, entityID)
	return b.SubscribeChanges(ctx, pattern, handler)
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
