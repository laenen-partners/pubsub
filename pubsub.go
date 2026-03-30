// Package pubsub defines the interface for publish/subscribe messaging
// used by the stream package. Adapters for NATS, Redis, and in-process
// channels are provided in sub-packages.
package pubsub

import "context"

// PubSub is the minimal publish/subscribe interface required by the
// stream Broker. Topics use dot-separated segments with optional
// wildcards: * matches one segment, > matches the rest.
type PubSub interface {
	Publish(ctx context.Context, topic string, data []byte) error
	Subscribe(ctx context.Context, topic string, handler func(data []byte)) (Subscription, error)
	// QueueSubscribe works like Subscribe but joins a named group.
	// Only one member of each group receives a given message, enabling
	// competing-consumer / work-queue patterns. Adapters that lack
	// native queue groups (e.g. Redis Pub/Sub, in-process channels)
	// fall back to regular fan-out Subscribe.
	QueueSubscribe(ctx context.Context, topic string, group string, handler func(data []byte)) (Subscription, error)
	Close(ctx context.Context) error
}

// Subscription represents an active topic subscription.
type Subscription interface {
	Unsubscribe() error
}
