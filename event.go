package pubsub

import (
	"context"
	"encoding/json"
	"fmt"
)

// EventTopic builds a scoped event topic:
// "<tenant>.<workspace>.event.<domain>.<name>".
func (b *Bus) EventTopic(domain, name string) string {
	return fmt.Sprintf("%s.%s.event.%s.%s",
		b.scope.Tenant, b.scope.Workspace, domain, name)
}

// PublishEvent publishes a single typed domain event.
func PublishEvent[T any](ctx context.Context, b *Bus, domain, name string, event T) error {
	topic := b.EventTopic(domain, name)
	return b.publishEnvelope(ctx, "event", topic, event)
}

// PublishEvents publishes multiple events of the same type to the same topic.
func PublishEvents[T any](ctx context.Context, b *Bus, domain, name string, events []T) error {
	for _, e := range events {
		if err := PublishEvent(ctx, b, domain, name, e); err != nil {
			return err
		}
	}
	return nil
}

// SubscribeEvent subscribes to a specific event topic and deserializes
// the payload into T. The pattern should include scope segments, e.g.
// "acme.*.event.order.placed" or use EventPattern for convenience.
func SubscribeEvent[T any](ctx context.Context, b *Bus, pattern string, handler func(context.Context, Envelope, T)) (Subscription, error) {
	return b.ps.Subscribe(ctx, pattern, func(data []byte) {
		var env Envelope
		if err := json.Unmarshal(data, &env); err != nil {
			return
		}
		var event T
		if err := json.Unmarshal(env.Data, &event); err != nil {
			return
		}
		handler(ctx, env, event)
	})
}

// QueueSubscribeEvent subscribes to an event topic as part of a named
// consumer group. Only one member of the group receives each message.
func QueueSubscribeEvent[T any](ctx context.Context, b *Bus, pattern, group string, handler func(context.Context, Envelope, T)) (Subscription, error) {
	return b.ps.QueueSubscribe(ctx, pattern, group, func(data []byte) {
		var env Envelope
		if err := json.Unmarshal(data, &env); err != nil {
			return
		}
		var event T
		if err := json.Unmarshal(env.Data, &event); err != nil {
			return
		}
		handler(ctx, env, event)
	})
}

// SubscribeManyEvents subscribes to multiple event topic patterns,
// routing all matches to a single handler. Returns all subscriptions.
func SubscribeManyEvents[T any](ctx context.Context, b *Bus, patterns []string, handler func(context.Context, Envelope, T)) ([]Subscription, error) {
	subs := make([]Subscription, 0, len(patterns))
	for _, p := range patterns {
		sub, err := SubscribeEvent(ctx, b, p, handler)
		if err != nil {
			for _, s := range subs {
				_ = s.Unsubscribe()
			}
			return nil, err
		}
		subs = append(subs, sub)
	}
	return subs, nil
}
