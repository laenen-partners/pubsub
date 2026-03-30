// Package natspubsub adapts a *nats.Conn to the pubsub.PubSub interface.
package natspubsub

import (
	"context"

	"github.com/laenen-partners/pubsub"
	"github.com/nats-io/nats.go"
)

// NatsPubSub wraps a NATS connection as a PubSub.
type NatsPubSub struct {
	conn *nats.Conn
}

// New creates a PubSub backed by an existing NATS connection.
func New(conn *nats.Conn) *NatsPubSub {
	return &NatsPubSub{conn: conn}
}

func (n *NatsPubSub) Publish(_ context.Context, topic string, data []byte) error {
	return n.conn.Publish(topic, data)
}

func (n *NatsPubSub) Subscribe(_ context.Context, topic string, handler func([]byte)) (pubsub.Subscription, error) {
	return n.conn.Subscribe(topic, func(msg *nats.Msg) {
		handler(msg.Data)
	})
}

func (n *NatsPubSub) QueueSubscribe(_ context.Context, topic string, group string, handler func([]byte)) (pubsub.Subscription, error) {
	return n.conn.QueueSubscribe(topic, group, func(msg *nats.Msg) {
		handler(msg.Data)
	})
}

func (n *NatsPubSub) Close(_ context.Context) error {
	return n.conn.Drain()
}
