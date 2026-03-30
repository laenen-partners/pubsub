package pubsub_test

import (
	"context"
	"errors"
	"math"
	"sync"
	"testing"
	"time"

	"github.com/laenen-partners/pubsub"
	"github.com/laenen-partners/pubsub/chanpubsub"
)

type OrderPlaced struct {
	OrderID string  `json:"order_id"`
	Amount  float64 `json:"amount"`
}

type UserSignedUp struct {
	UserID string `json:"user_id"`
	Email  string `json:"email"`
}

// failingPubSub is a mock that fails Subscribe after N successful calls.
type failingPubSub struct {
	inner     pubsub.PubSub
	failAfter int
	subCount  int
	pubErr    error
}

func (f *failingPubSub) Publish(ctx context.Context, topic string, data []byte) error {
	if f.pubErr != nil {
		return f.pubErr
	}
	return f.inner.Publish(ctx, topic, data)
}

func (f *failingPubSub) Subscribe(ctx context.Context, topic string, handler func([]byte)) (pubsub.Subscription, error) {
	f.subCount++
	if f.subCount > f.failAfter {
		return nil, errors.New("subscribe failed")
	}
	return f.inner.Subscribe(ctx, topic, handler)
}

func (f *failingPubSub) QueueSubscribe(ctx context.Context, topic string, group string, handler func([]byte)) (pubsub.Subscription, error) {
	return f.Subscribe(ctx, topic, handler)
}

func (f *failingPubSub) Close(ctx context.Context) error {
	return f.inner.Close(ctx)
}

func newTestBus() *pubsub.Bus {
	return pubsub.NewBus(chanpubsub.New(), "test-service",
		pubsub.WithScope("acme", "engineering"))
}

func TestPublishSubscribeChange(t *testing.T) {
	bus := newTestBus()
	ctx := context.Background()
	defer bus.Close(ctx)

	got := make(chan pubsub.ChangeNotification, 1)
	pattern := pubsub.ChangePattern("acme", "engineering", "user", "*", "updated")
	sub, err := bus.SubscribeChanges(ctx, pattern, func(_ context.Context, _ pubsub.Envelope, cn pubsub.ChangeNotification) {
		got <- cn
	})
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Unsubscribe()

	time.Sleep(50 * time.Millisecond)

	err = bus.PublishChange(ctx, pubsub.ChangeNotification{
		Entity:   "user",
		EntityID: "u-123",
		Action:   "updated",
	})
	if err != nil {
		t.Fatal(err)
	}

	select {
	case cn := <-got:
		if cn.Entity != "user" || cn.EntityID != "u-123" || cn.Action != "updated" {
			t.Errorf("unexpected change notification: %+v", cn)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timeout waiting for change notification")
	}
}

func TestPublishChanges(t *testing.T) {
	bus := newTestBus()
	ctx := context.Background()
	defer bus.Close(ctx)

	var mu sync.Mutex
	var received []pubsub.ChangeNotification

	pattern := pubsub.ChangePattern("acme", "engineering", "user", "*", ">")
	sub, err := bus.SubscribeChanges(ctx, pattern, func(_ context.Context, _ pubsub.Envelope, cn pubsub.ChangeNotification) {
		mu.Lock()
		received = append(received, cn)
		mu.Unlock()
	})
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Unsubscribe()

	time.Sleep(50 * time.Millisecond)

	changes := []pubsub.ChangeNotification{
		{Entity: "user", EntityID: "u-1", Action: "created"},
		{Entity: "user", EntityID: "u-2", Action: "updated"},
		{Entity: "user", EntityID: "u-3", Action: "deleted"},
	}
	if err := bus.PublishChanges(ctx, changes); err != nil {
		t.Fatal(err)
	}

	time.Sleep(500 * time.Millisecond)

	mu.Lock()
	defer mu.Unlock()
	if len(received) != 3 {
		t.Fatalf("expected 3 changes, got %d", len(received))
	}
}

func TestSubscribeManyChanges(t *testing.T) {
	bus := newTestBus()
	ctx := context.Background()
	defer bus.Close(ctx)

	got := make(chan pubsub.ChangeNotification, 2)
	patterns := []string{
		pubsub.ChangePattern("acme", "engineering", "user", "*", "created"),
		pubsub.ChangePattern("acme", "engineering", "order", "*", "created"),
	}
	subs, err := bus.SubscribeManyChanges(ctx, patterns, func(_ context.Context, _ pubsub.Envelope, cn pubsub.ChangeNotification) {
		got <- cn
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		for _, s := range subs {
			s.Unsubscribe()
		}
	}()

	time.Sleep(50 * time.Millisecond)

	bus.PublishChange(ctx, pubsub.ChangeNotification{Entity: "user", EntityID: "u-1", Action: "created"})
	bus.PublishChange(ctx, pubsub.ChangeNotification{Entity: "order", EntityID: "o-1", Action: "created"})

	for range 2 {
		select {
		case <-got:
		case <-time.After(5 * time.Second):
			t.Fatal("timeout")
		}
	}
}

func TestPublishSubscribeEvent(t *testing.T) {
	bus := newTestBus()
	ctx := context.Background()
	defer bus.Close(ctx)

	got := make(chan OrderPlaced, 1)
	pattern := pubsub.EventPattern("acme", "engineering", "order", "placed")
	sub, err := pubsub.SubscribeEvent(ctx, bus, pattern, func(_ context.Context, _ pubsub.Envelope, e OrderPlaced) {
		got <- e
	})
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Unsubscribe()

	time.Sleep(50 * time.Millisecond)

	err = pubsub.PublishEvent(ctx, bus, "order", "placed", OrderPlaced{
		OrderID: "ord-456",
		Amount:  99.95,
	})
	if err != nil {
		t.Fatal(err)
	}

	select {
	case e := <-got:
		if e.OrderID != "ord-456" || e.Amount != 99.95 {
			t.Errorf("unexpected event: %+v", e)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timeout waiting for event")
	}
}

func TestPublishEvents(t *testing.T) {
	bus := newTestBus()
	ctx := context.Background()
	defer bus.Close(ctx)

	var mu sync.Mutex
	var received []OrderPlaced

	pattern := pubsub.EventPattern("acme", "engineering", "order", "placed")
	sub, err := pubsub.SubscribeEvent(ctx, bus, pattern, func(_ context.Context, _ pubsub.Envelope, e OrderPlaced) {
		mu.Lock()
		received = append(received, e)
		mu.Unlock()
	})
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Unsubscribe()

	time.Sleep(50 * time.Millisecond)

	events := []OrderPlaced{
		{OrderID: "o-1", Amount: 10.0},
		{OrderID: "o-2", Amount: 20.0},
	}
	if err := pubsub.PublishEvents(ctx, bus, "order", "placed", events); err != nil {
		t.Fatal(err)
	}

	time.Sleep(500 * time.Millisecond)

	mu.Lock()
	defer mu.Unlock()
	if len(received) != 2 {
		t.Fatalf("expected 2 events, got %d", len(received))
	}
}

func TestSubscribeManyEvents(t *testing.T) {
	bus := newTestBus()
	ctx := context.Background()
	defer bus.Close(ctx)

	got := make(chan OrderPlaced, 2)
	patterns := []string{
		pubsub.EventPattern("acme", "engineering", "order", "placed"),
		pubsub.EventPattern("acme", "engineering", "order", "shipped"),
	}
	subs, err := pubsub.SubscribeManyEvents(ctx, bus, patterns, func(_ context.Context, _ pubsub.Envelope, e OrderPlaced) {
		got <- e
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		for _, s := range subs {
			s.Unsubscribe()
		}
	}()

	time.Sleep(50 * time.Millisecond)

	pubsub.PublishEvent(ctx, bus, "order", "placed", OrderPlaced{OrderID: "o-1", Amount: 10.0})
	pubsub.PublishEvent(ctx, bus, "order", "shipped", OrderPlaced{OrderID: "o-2", Amount: 20.0})

	for range 2 {
		select {
		case <-got:
		case <-time.After(5 * time.Second):
			t.Fatal("timeout")
		}
	}
}

func TestEnvelopeMetadata(t *testing.T) {
	bus := newTestBus()
	ctx := context.Background()
	defer bus.Close(ctx)

	got := make(chan pubsub.Envelope, 1)
	pattern := pubsub.ChangePattern("acme", "engineering", "user", "*", "created")
	sub, err := bus.SubscribeChanges(ctx, pattern, func(_ context.Context, env pubsub.Envelope, _ pubsub.ChangeNotification) {
		got <- env
	})
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Unsubscribe()

	time.Sleep(50 * time.Millisecond)

	before := time.Now().UTC().Add(-time.Second)
	bus.PublishChange(ctx, pubsub.ChangeNotification{Entity: "user", EntityID: "u-1", Action: "created"})

	select {
	case env := <-got:
		if env.ID == "" {
			t.Error("envelope ID should not be empty")
		}
		if env.Type != "change" {
			t.Errorf("expected type 'change', got %q", env.Type)
		}
		if env.Source != "test-service" {
			t.Errorf("expected source 'test-service', got %q", env.Source)
		}
		if env.Time.Before(before) {
			t.Errorf("envelope time %v is before test start %v", env.Time, before)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timeout")
	}
}

func TestChangeTopic(t *testing.T) {
	bus := pubsub.NewBus(chanpubsub.New(), "svc", pubsub.WithScope("acme", "eng"))
	got := bus.ChangeTopic("user", "u-1", "updated")
	want := "acme.eng.change.user.u-1.updated"
	if got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}

func TestEventTopic(t *testing.T) {
	bus := pubsub.NewBus(chanpubsub.New(), "svc", pubsub.WithScope("acme", "eng"))
	got := bus.EventTopic("order", "placed")
	want := "acme.eng.event.order.placed"
	if got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}

func TestDefaultScope(t *testing.T) {
	bus := pubsub.NewBus(chanpubsub.New(), "svc")
	got := bus.ChangeTopic("user", "u-1", "updated")
	want := "_._.change.user.u-1.updated"
	if got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}

func TestPubSubAccessor(t *testing.T) {
	ps := chanpubsub.New()
	bus := pubsub.NewBus(ps, "svc")
	if bus.PubSub() != ps {
		t.Error("PubSub() should return the underlying transport")
	}
}

func TestChangePatternWithoutAction(t *testing.T) {
	got := pubsub.ChangePattern("acme", "*", "user", ">", "")
	want := "acme.*.change.user.>"
	if got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}

func TestSubscribeChangesIgnoresMalformedEnvelope(t *testing.T) {
	ps := chanpubsub.New()
	ctx := context.Background()
	defer ps.Close(ctx)

	bus := pubsub.NewBus(ps, "svc", pubsub.WithScope("t", "w"))

	got := make(chan struct{}, 1)
	sub, err := bus.SubscribeChanges(ctx, "t.w.change.>", func(_ context.Context, _ pubsub.Envelope, _ pubsub.ChangeNotification) {
		got <- struct{}{}
	})
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Unsubscribe()

	time.Sleep(50 * time.Millisecond)

	// Publish raw invalid JSON directly on the transport
	ps.Publish(ctx, "t.w.change.user.u-1.updated", []byte("not json"))

	select {
	case <-got:
		t.Fatal("handler should not be called for malformed envelope")
	case <-time.After(200 * time.Millisecond):
	}
}

func TestSubscribeChangesIgnoresInvalidPayload(t *testing.T) {
	ps := chanpubsub.New()
	ctx := context.Background()
	defer ps.Close(ctx)

	bus := pubsub.NewBus(ps, "svc", pubsub.WithScope("t", "w"))

	got := make(chan struct{}, 1)
	sub, err := bus.SubscribeChanges(ctx, "t.w.change.>", func(_ context.Context, _ pubsub.Envelope, _ pubsub.ChangeNotification) {
		got <- struct{}{}
	})
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Unsubscribe()

	time.Sleep(50 * time.Millisecond)

	// Valid envelope JSON but Data field is not valid ChangeNotification JSON
	ps.Publish(ctx, "t.w.change.user.u-1.updated", []byte(`{"id":"x","type":"change","source":"s","time":"2026-01-01T00:00:00Z","data":"not json"}`))

	select {
	case <-got:
		t.Fatal("handler should not be called for invalid payload data")
	case <-time.After(200 * time.Millisecond):
	}
}

func TestSubscribeEventIgnoresMalformedEnvelope(t *testing.T) {
	ps := chanpubsub.New()
	ctx := context.Background()
	defer ps.Close(ctx)

	bus := pubsub.NewBus(ps, "svc", pubsub.WithScope("t", "w"))

	got := make(chan struct{}, 1)
	sub, err := pubsub.SubscribeEvent(ctx, bus, "t.w.event.>", func(_ context.Context, _ pubsub.Envelope, _ OrderPlaced) {
		got <- struct{}{}
	})
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Unsubscribe()

	time.Sleep(50 * time.Millisecond)

	ps.Publish(ctx, "t.w.event.order.placed", []byte("not json"))

	select {
	case <-got:
		t.Fatal("handler should not be called for malformed envelope")
	case <-time.After(200 * time.Millisecond):
	}
}

func TestSubscribeEventIgnoresInvalidPayload(t *testing.T) {
	ps := chanpubsub.New()
	ctx := context.Background()
	defer ps.Close(ctx)

	bus := pubsub.NewBus(ps, "svc", pubsub.WithScope("t", "w"))

	got := make(chan struct{}, 1)
	sub, err := pubsub.SubscribeEvent(ctx, bus, "t.w.event.>", func(_ context.Context, _ pubsub.Envelope, _ OrderPlaced) {
		got <- struct{}{}
	})
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Unsubscribe()

	time.Sleep(50 * time.Millisecond)

	ps.Publish(ctx, "t.w.event.order.placed", []byte(`{"id":"x","type":"event","source":"s","time":"2026-01-01T00:00:00Z","data":"not json"}`))

	select {
	case <-got:
		t.Fatal("handler should not be called for invalid payload data")
	case <-time.After(200 * time.Millisecond):
	}
}

func TestPublishEventMarshalError(t *testing.T) {
	bus := newTestBus()
	ctx := context.Background()

	// math.NaN() cannot be marshaled to JSON
	err := pubsub.PublishEvent(ctx, bus, "test", "fail", math.NaN())
	if err == nil {
		t.Fatal("expected marshal error for NaN")
	}
}

func TestPublishEventsMarshalError(t *testing.T) {
	bus := newTestBus()
	ctx := context.Background()

	err := pubsub.PublishEvents(ctx, bus, "test", "fail", []float64{math.NaN()})
	if err == nil {
		t.Fatal("expected marshal error for NaN")
	}
}

func TestPublishChangesStopsOnError(t *testing.T) {
	ctx := context.Background()
	fps := &failingPubSub{inner: chanpubsub.New(), pubErr: errors.New("pub failed")}
	bus := pubsub.NewBus(fps, "svc", pubsub.WithScope("t", "w"))

	err := bus.PublishChanges(ctx, []pubsub.ChangeNotification{
		{Entity: "user", EntityID: "u-1", Action: "created"},
		{Entity: "user", EntityID: "u-2", Action: "created"},
	})
	if err == nil {
		t.Fatal("expected error from PublishChanges")
	}
}

func TestSubscribeManyChangesRollbackOnError(t *testing.T) {
	ctx := context.Background()
	fps := &failingPubSub{inner: chanpubsub.New(), failAfter: 1}
	bus := pubsub.NewBus(fps, "svc", pubsub.WithScope("t", "w"))

	_, err := bus.SubscribeManyChanges(ctx, []string{
		"t.w.change.user.*.created",
		"t.w.change.order.*.created", // this one will fail
	}, func(_ context.Context, _ pubsub.Envelope, _ pubsub.ChangeNotification) {})
	if err == nil {
		t.Fatal("expected error from SubscribeManyChanges")
	}
}

func TestSubscribeManyEventsRollbackOnError(t *testing.T) {
	ctx := context.Background()
	fps := &failingPubSub{inner: chanpubsub.New(), failAfter: 1}
	bus := pubsub.NewBus(fps, "svc", pubsub.WithScope("t", "w"))

	_, err := pubsub.SubscribeManyEvents(ctx, bus, []string{
		"t.w.event.order.placed",
		"t.w.event.order.shipped", // this one will fail
	}, func(_ context.Context, _ pubsub.Envelope, _ OrderPlaced) {})
	if err == nil {
		t.Fatal("expected error from SubscribeManyEvents")
	}
}

func TestQueueSubscribeChanges(t *testing.T) {
	bus := newTestBus()
	ctx := context.Background()
	defer bus.Close(ctx)

	got := make(chan pubsub.ChangeNotification, 1)
	pattern := pubsub.ChangePattern("acme", "engineering", "user", "*", "updated")
	sub, err := bus.QueueSubscribeChanges(ctx, pattern, "worker-group", func(_ context.Context, _ pubsub.Envelope, cn pubsub.ChangeNotification) {
		got <- cn
	})
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Unsubscribe()

	time.Sleep(50 * time.Millisecond)

	bus.NotifyUpdated(ctx, "user", "u-1")

	select {
	case cn := <-got:
		if cn.Action != pubsub.ActionUpdated || cn.EntityID != "u-1" {
			t.Errorf("unexpected: %+v", cn)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timeout")
	}
}

func TestQueueSubscribeEntity(t *testing.T) {
	bus := newTestBus()
	ctx := context.Background()
	defer bus.Close(ctx)

	got := make(chan pubsub.ChangeNotification, 1)
	sub, err := bus.QueueSubscribeEntity(ctx, "order", "order-workers", func(_ context.Context, _ pubsub.Envelope, cn pubsub.ChangeNotification) {
		got <- cn
	})
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Unsubscribe()

	time.Sleep(50 * time.Millisecond)

	bus.NotifyCreated(ctx, "order", "o-1")

	select {
	case cn := <-got:
		if cn.Entity != "order" || cn.EntityID != "o-1" {
			t.Errorf("unexpected: %+v", cn)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timeout")
	}
}

func TestQueueSubscribeEntityID(t *testing.T) {
	bus := newTestBus()
	ctx := context.Background()
	defer bus.Close(ctx)

	got := make(chan pubsub.ChangeNotification, 1)
	sub, err := bus.QueueSubscribeEntityID(ctx, "user", "u-5", "detail-workers", func(_ context.Context, _ pubsub.Envelope, cn pubsub.ChangeNotification) {
		got <- cn
	})
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Unsubscribe()

	time.Sleep(50 * time.Millisecond)

	bus.NotifyUpdated(ctx, "user", "u-5")

	select {
	case cn := <-got:
		if cn.EntityID != "u-5" {
			t.Errorf("unexpected: %+v", cn)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timeout")
	}
}

func TestQueueSubscribeEvent(t *testing.T) {
	bus := newTestBus()
	ctx := context.Background()
	defer bus.Close(ctx)

	got := make(chan OrderPlaced, 1)
	pattern := pubsub.EventPattern("acme", "engineering", "order", "placed")
	sub, err := pubsub.QueueSubscribeEvent(ctx, bus, pattern, "order-processors", func(_ context.Context, _ pubsub.Envelope, e OrderPlaced) {
		got <- e
	})
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Unsubscribe()

	time.Sleep(50 * time.Millisecond)

	pubsub.PublishEvent(ctx, bus, "order", "placed", OrderPlaced{OrderID: "o-99", Amount: 42.0})

	select {
	case e := <-got:
		if e.OrderID != "o-99" || e.Amount != 42.0 {
			t.Errorf("unexpected: %+v", e)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timeout")
	}
}

func TestNotifyCreated(t *testing.T) {
	bus := newTestBus()
	ctx := context.Background()
	defer bus.Close(ctx)

	got := make(chan pubsub.ChangeNotification, 1)
	sub, _ := bus.SubscribeEntity(ctx, "user", func(_ context.Context, _ pubsub.Envelope, cn pubsub.ChangeNotification) {
		got <- cn
	})
	defer sub.Unsubscribe()
	time.Sleep(50 * time.Millisecond)

	bus.NotifyCreated(ctx, "user", "u-1")

	select {
	case cn := <-got:
		if cn.Action != pubsub.ActionCreated || cn.EntityID != "u-1" {
			t.Errorf("unexpected: %+v", cn)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timeout")
	}
}

func TestNotifyUpdated(t *testing.T) {
	bus := newTestBus()
	ctx := context.Background()
	defer bus.Close(ctx)

	got := make(chan pubsub.ChangeNotification, 1)
	sub, _ := bus.SubscribeEntityID(ctx, "user", "u-1", func(_ context.Context, _ pubsub.Envelope, cn pubsub.ChangeNotification) {
		got <- cn
	})
	defer sub.Unsubscribe()
	time.Sleep(50 * time.Millisecond)

	bus.NotifyUpdated(ctx, "user", "u-1")

	select {
	case cn := <-got:
		if cn.Action != pubsub.ActionUpdated {
			t.Errorf("expected updated, got %q", cn.Action)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timeout")
	}
}

func TestNotifyDeleted(t *testing.T) {
	bus := newTestBus()
	ctx := context.Background()
	defer bus.Close(ctx)

	got := make(chan pubsub.ChangeNotification, 1)
	sub, _ := bus.SubscribeEntity(ctx, "order", func(_ context.Context, _ pubsub.Envelope, cn pubsub.ChangeNotification) {
		got <- cn
	})
	defer sub.Unsubscribe()
	time.Sleep(50 * time.Millisecond)

	bus.NotifyDeleted(ctx, "order", "o-1")

	select {
	case cn := <-got:
		if cn.Action != pubsub.ActionDeleted {
			t.Errorf("expected deleted, got %q", cn.Action)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timeout")
	}
}

func TestNotifyArchivedRestored(t *testing.T) {
	bus := newTestBus()
	ctx := context.Background()
	defer bus.Close(ctx)

	got := make(chan pubsub.ChangeNotification, 2)
	sub, _ := bus.SubscribeEntityID(ctx, "project", "p-1", func(_ context.Context, _ pubsub.Envelope, cn pubsub.ChangeNotification) {
		got <- cn
	})
	defer sub.Unsubscribe()
	time.Sleep(50 * time.Millisecond)

	bus.NotifyArchived(ctx, "project", "p-1")
	bus.NotifyRestored(ctx, "project", "p-1")

	actions := map[string]bool{}
	for range 2 {
		select {
		case cn := <-got:
			actions[cn.Action] = true
		case <-time.After(5 * time.Second):
			t.Fatal("timeout")
		}
	}
	if !actions[pubsub.ActionArchived] || !actions[pubsub.ActionRestored] {
		t.Errorf("expected archived and restored, got %v", actions)
	}
}

func TestNotifyManyCreated(t *testing.T) {
	bus := newTestBus()
	ctx := context.Background()
	defer bus.Close(ctx)

	var mu sync.Mutex
	var received []pubsub.ChangeNotification

	sub, _ := bus.SubscribeEntity(ctx, "user", func(_ context.Context, _ pubsub.Envelope, cn pubsub.ChangeNotification) {
		mu.Lock()
		received = append(received, cn)
		mu.Unlock()
	})
	defer sub.Unsubscribe()
	time.Sleep(50 * time.Millisecond)

	bus.NotifyManyCreated(ctx, "user", []string{"u-1", "u-2", "u-3"})

	time.Sleep(500 * time.Millisecond)
	mu.Lock()
	defer mu.Unlock()
	if len(received) != 3 {
		t.Fatalf("expected 3, got %d", len(received))
	}
	for _, cn := range received {
		if cn.Action != pubsub.ActionCreated {
			t.Errorf("expected created, got %q", cn.Action)
		}
	}
}

func TestNotifyManyUpdated(t *testing.T) {
	bus := newTestBus()
	ctx := context.Background()
	defer bus.Close(ctx)

	var mu sync.Mutex
	var received []pubsub.ChangeNotification

	sub, _ := bus.SubscribeEntity(ctx, "user", func(_ context.Context, _ pubsub.Envelope, cn pubsub.ChangeNotification) {
		mu.Lock()
		received = append(received, cn)
		mu.Unlock()
	})
	defer sub.Unsubscribe()
	time.Sleep(50 * time.Millisecond)

	bus.NotifyManyUpdated(ctx, "user", []string{"u-1", "u-2"})

	time.Sleep(500 * time.Millisecond)
	mu.Lock()
	defer mu.Unlock()
	if len(received) != 2 {
		t.Fatalf("expected 2, got %d", len(received))
	}
}

func TestNotifyManyDeleted(t *testing.T) {
	bus := newTestBus()
	ctx := context.Background()
	defer bus.Close(ctx)

	var mu sync.Mutex
	var received []pubsub.ChangeNotification

	sub, _ := bus.SubscribeEntity(ctx, "user", func(_ context.Context, _ pubsub.Envelope, cn pubsub.ChangeNotification) {
		mu.Lock()
		received = append(received, cn)
		mu.Unlock()
	})
	defer sub.Unsubscribe()
	time.Sleep(50 * time.Millisecond)

	bus.NotifyManyDeleted(ctx, "user", []string{"u-1", "u-2"})

	time.Sleep(500 * time.Millisecond)
	mu.Lock()
	defer mu.Unlock()
	if len(received) != 2 {
		t.Fatalf("expected 2, got %d", len(received))
	}
}

func TestNotifyManyArchivedRestored(t *testing.T) {
	bus := newTestBus()
	ctx := context.Background()
	defer bus.Close(ctx)

	var mu sync.Mutex
	var received []pubsub.ChangeNotification

	sub, _ := bus.SubscribeEntity(ctx, "project", func(_ context.Context, _ pubsub.Envelope, cn pubsub.ChangeNotification) {
		mu.Lock()
		received = append(received, cn)
		mu.Unlock()
	})
	defer sub.Unsubscribe()
	time.Sleep(50 * time.Millisecond)

	bus.NotifyManyArchived(ctx, "project", []string{"p-1", "p-2"})
	bus.NotifyManyRestored(ctx, "project", []string{"p-3"})

	time.Sleep(500 * time.Millisecond)
	mu.Lock()
	defer mu.Unlock()
	if len(received) != 3 {
		t.Fatalf("expected 3, got %d", len(received))
	}
}

func TestSubscribeEntityDoesNotMatchOtherEntities(t *testing.T) {
	bus := newTestBus()
	ctx := context.Background()
	defer bus.Close(ctx)

	got := make(chan struct{}, 1)
	sub, _ := bus.SubscribeEntity(ctx, "user", func(_ context.Context, _ pubsub.Envelope, _ pubsub.ChangeNotification) {
		got <- struct{}{}
	})
	defer sub.Unsubscribe()
	time.Sleep(50 * time.Millisecond)

	bus.NotifyCreated(ctx, "order", "o-1")

	select {
	case <-got:
		t.Fatal("should not receive notifications for a different entity")
	case <-time.After(200 * time.Millisecond):
	}
}

func TestSubscribeEntityIDDoesNotMatchOtherIDs(t *testing.T) {
	bus := newTestBus()
	ctx := context.Background()
	defer bus.Close(ctx)

	got := make(chan struct{}, 1)
	sub, _ := bus.SubscribeEntityID(ctx, "user", "u-1", func(_ context.Context, _ pubsub.Envelope, _ pubsub.ChangeNotification) {
		got <- struct{}{}
	})
	defer sub.Unsubscribe()
	time.Sleep(50 * time.Millisecond)

	bus.NotifyUpdated(ctx, "user", "u-999")

	select {
	case <-got:
		t.Fatal("should not receive notifications for a different entity ID")
	case <-time.After(200 * time.Millisecond):
	}
}

// mockScopeProvider implements pubsub.ScopeProvider for testing.
type mockScopeProvider struct {
	tenant    string
	workspace string
}

func (m mockScopeProvider) TenantID() string    { return m.tenant }
func (m mockScopeProvider) WorkspaceID() string { return m.workspace }

func TestWithScopeFrom(t *testing.T) {
	sp := mockScopeProvider{tenant: "acme", workspace: "eng"}
	bus := pubsub.NewBus(chanpubsub.New(), "svc", pubsub.WithScopeFrom(sp))

	got := bus.ChangeTopic("user", "u-1", "updated")
	want := "acme.eng.change.user.u-1.updated"
	if got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}

func TestWithScopeFromRoundTrip(t *testing.T) {
	ps := chanpubsub.New()
	ctx := context.Background()
	defer ps.Close(ctx)

	sp := mockScopeProvider{tenant: "corp", workspace: "platform"}
	bus := pubsub.NewBus(ps, "svc", pubsub.WithScopeFrom(sp))

	got := make(chan pubsub.ChangeNotification, 1)
	sub, err := bus.SubscribeEntity(ctx, "user", func(_ context.Context, _ pubsub.Envelope, cn pubsub.ChangeNotification) {
		got <- cn
	})
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Unsubscribe()

	time.Sleep(50 * time.Millisecond)

	bus.NotifyCreated(ctx, "user", "u-1")

	select {
	case cn := <-got:
		if cn.EntityID != "u-1" || cn.Action != pubsub.ActionCreated {
			t.Errorf("unexpected: %+v", cn)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timeout")
	}
}

func TestActionConstants(t *testing.T) {
	if pubsub.ActionCreated != "created" {
		t.Errorf("ActionCreated = %q", pubsub.ActionCreated)
	}
	if pubsub.ActionUpdated != "updated" {
		t.Errorf("ActionUpdated = %q", pubsub.ActionUpdated)
	}
	if pubsub.ActionDeleted != "deleted" {
		t.Errorf("ActionDeleted = %q", pubsub.ActionDeleted)
	}
	if pubsub.ActionArchived != "archived" {
		t.Errorf("ActionArchived = %q", pubsub.ActionArchived)
	}
	if pubsub.ActionRestored != "restored" {
		t.Errorf("ActionRestored = %q", pubsub.ActionRestored)
	}
}

func TestCrossTenantWildcard(t *testing.T) {
	ps := chanpubsub.New()
	ctx := context.Background()
	defer ps.Close(ctx)

	busA := pubsub.NewBus(ps, "svc-a", pubsub.WithScope("tenant-a", "ws-1"))
	busB := pubsub.NewBus(ps, "svc-b", pubsub.WithScope("tenant-b", "ws-1"))

	got := make(chan pubsub.ChangeNotification, 2)
	// Subscribe across all tenants and workspaces
	pattern := pubsub.ChangePattern("*", "*", "user", "*", "created")
	sub, err := busA.SubscribeChanges(ctx, pattern, func(_ context.Context, _ pubsub.Envelope, cn pubsub.ChangeNotification) {
		got <- cn
	})
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Unsubscribe()

	time.Sleep(50 * time.Millisecond)

	busA.PublishChange(ctx, pubsub.ChangeNotification{Entity: "user", EntityID: "u-1", Action: "created"})
	busB.PublishChange(ctx, pubsub.ChangeNotification{Entity: "user", EntityID: "u-2", Action: "created"})

	for range 2 {
		select {
		case <-got:
		case <-time.After(5 * time.Second):
			t.Fatal("timeout waiting for cross-tenant message")
		}
	}
}
