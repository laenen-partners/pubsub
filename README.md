# pubsub

A transport-agnostic publish/subscribe module for Go with typed messaging, multi-tenant scoping, and pluggable adapters.

## Installation

```bash
go get github.com/laenen-partners/pubsub
```

## Architecture

```
┌──────────────────────────────────────────────────────┐
│  Bus (typed messaging layer)                         │
│  Envelope, ChangeNotification, Domain Events         │
│  Scoped topics: <tenant>.<workspace>.<category>...   │
├──────────────────────────────────────────────────────┤
│  PubSub interface (transport layer)                  │
│  Publish(ctx, topic, []byte)                         │
│  Subscribe(ctx, topic, handler)                      │
├───────────┬──────────────┬───────────────────────────┤
│  Channel  │     NATS     │          Redis            │
└───────────┴──────────────┴───────────────────────────┘
```

The module is split into two layers:

- **Transport layer** — the `PubSub` interface operating on raw `[]byte` payloads. Adapters for NATS, Redis, and in-process channels implement this interface.
- **Typed messaging layer** — the `Bus` struct wraps a `PubSub` transport and provides structured messaging with envelopes, scoping, change notifications, and domain events.

## Transport Adapters

### In-Process Channels

Zero-dependency adapter for development and testing:

```go
import "github.com/laenen-partners/pubsub/chanpubsub"

ps := chanpubsub.New()
```

### NATS

```go
import (
    "github.com/laenen-partners/pubsub/natspubsub"
    "github.com/nats-io/nats.go"
)

nc, _ := nats.Connect(nats.DefaultURL)
ps := natspubsub.New(nc)
```

### Redis

```go
import (
    "github.com/laenen-partners/pubsub/redispubsub"
    "github.com/redis/go-redis/v9"
)

client := redis.NewClient(&redis.Options{Addr: "localhost:6379"})
ps := redispubsub.New(client)
```

## The Bus

The `Bus` provides typed messaging on top of any `PubSub` transport:

```go
import "github.com/laenen-partners/pubsub"

bus := pubsub.NewBus(ps, "order-service",
    pubsub.WithScope("acme", "engineering"),
)
defer bus.Close(ctx)
```

- **`ps`** — any `PubSub` adapter (channel, NATS, Redis).
- **`"order-service"`** — identifies the source in every envelope.
- **`WithScope`** — prefixes all topics with `<tenant>.<workspace>`.

### Scope from Identity Context

If you use [`github.com/laenen-partners/identity`](https://github.com/laenen-partners/identity), the Bus can extract tenant and workspace automatically:

```go
import "github.com/laenen-partners/identity"

id := identity.MustFromContext(ctx)
bus := pubsub.NewBus(ps, "order-service", pubsub.WithScopeFrom(id))
```

Any type implementing the `ScopeProvider` interface works:

```go
type ScopeProvider interface {
    TenantID() string
    WorkspaceID() string
}
```

## Topic Conventions

All topics follow a scoped, dot-separated hierarchy:

```
<tenant>.<workspace>.<category>.<segments...>
```

| Category | Format | Example |
|---|---|---|
| Change | `<tenant>.<workspace>.change.<entity>.<entityID>.<action>` | `acme.eng.change.user.u-123.updated` |
| Event | `<tenant>.<workspace>.event.<domain>.<past-tense>` | `acme.eng.event.order.placed` |

### Wildcards

Wildcards work across all adapters:

| Pattern | Matches |
|---|---|
| `*` | Exactly one segment |
| `>` | One or more remaining segments (must be last) |

## Standard Actions

The following action constants are provided for change notifications:

```go
pubsub.ActionCreated   // "created"
pubsub.ActionUpdated   // "updated"
pubsub.ActionDeleted   // "deleted"
pubsub.ActionArchived  // "archived"
pubsub.ActionRestored  // "restored"
```

## Change Notifications

Lightweight signals that an entity was mutated. Carry no domain data — consumers query the source of truth for current state.

### Notify Convenience Methods

The simplest way to publish change notifications:

```go
// Single entity notifications
bus.NotifyCreated(ctx, "user", "u-123")
bus.NotifyUpdated(ctx, "user", "u-123")
bus.NotifyDeleted(ctx, "user", "u-123")
bus.NotifyArchived(ctx, "user", "u-123")
bus.NotifyRestored(ctx, "user", "u-123")
```

### Batch Notifications

Notify multiple entity IDs of the same type in one call:

```go
// Bulk import created 50 users
bus.NotifyManyCreated(ctx, "user", []string{"u-1", "u-2", "u-3", ...})
bus.NotifyManyUpdated(ctx, "user", []string{"u-1", "u-2"})
bus.NotifyManyDeleted(ctx, "user", []string{"u-1", "u-2"})
bus.NotifyManyArchived(ctx, "project", []string{"p-1", "p-2"})
bus.NotifyManyRestored(ctx, "project", []string{"p-3"})
```

### Frontend Auto-Refresh (SSE Pattern)

A common use case is bridging change notifications to SSE events for frontend auto-refresh. The `SubscribeEntity` and `SubscribeEntityID` methods map directly to list and detail views:

```go
// List view — refreshes when any user is created, updated, deleted, etc.
sub, err := bus.SubscribeEntity(ctx, "user", func(ctx context.Context, env pubsub.Envelope, cn pubsub.ChangeNotification) {
    // Push SSE event to the connected client
    sse.Send(cn.Entity, cn.EntityID, cn.Action)
})

// Detail view — refreshes only when this specific user changes
sub, err := bus.SubscribeEntityID(ctx, "user", "u-123", func(ctx context.Context, env pubsub.Envelope, cn pubsub.ChangeNotification) {
    sse.Send(cn.Entity, cn.EntityID, cn.Action)
})
```

### Publish a Single Change (Low-Level)

For custom actions beyond the standard set:

```go
err := bus.PublishChange(ctx, pubsub.ChangeNotification{
    Entity:   "user",
    EntityID: "u-123",
    Action:   "suspended",
})
// Publishes to: acme.engineering.change.user.u-123.suspended
```

### Publish Multiple Changes

```go
err := bus.PublishChanges(ctx, []pubsub.ChangeNotification{
    {Entity: "user", EntityID: "u-1", Action: pubsub.ActionCreated},
    {Entity: "user", EntityID: "u-2", Action: pubsub.ActionUpdated},
    {Entity: "user", EntityID: "u-3", Action: pubsub.ActionDeleted},
})
```

### Subscribe with Pattern (Low-Level)

```go
// All user updates in this tenant/workspace
pattern := pubsub.ChangePattern("acme", "engineering", "user", "*", "updated")
sub, err := bus.SubscribeChanges(ctx, pattern, func(ctx context.Context, env pubsub.Envelope, cn pubsub.ChangeNotification) {
    fmt.Printf("User %s was %s (envelope ID: %s)\n", cn.EntityID, cn.Action, env.ID)
})
defer sub.Unsubscribe()
```

### Subscribe Across Tenants

```go
// All user deletions across all tenants and workspaces
pattern := pubsub.ChangePattern("*", "*", "user", "*", "deleted")
sub, err := bus.SubscribeChanges(ctx, pattern, handler)
```

### Subscribe to Multiple Patterns

```go
subs, err := bus.SubscribeManyChanges(ctx, []string{
    pubsub.ChangePattern("acme", "*", "user", "*", "created"),
    pubsub.ChangePattern("acme", "*", "order", "*", "created"),
}, handler)
defer func() {
    for _, s := range subs {
        s.Unsubscribe()
    }
}()
```

## Queue Subscribe (Competing Consumers)

For work-queue patterns where only one consumer in a group should process each message, use queue subscribe. NATS uses native queue groups; Redis and channel adapters fall back to regular subscribe.

### Queue Subscribe for Changes

```go
// Only one worker in "indexer" group processes each user change
sub, err := bus.QueueSubscribeEntity(ctx, "user", "indexer", func(ctx context.Context, env pubsub.Envelope, cn pubsub.ChangeNotification) {
    reindexUser(cn.EntityID)
})
```

### Queue Subscribe for a Specific Entity ID

```go
sub, err := bus.QueueSubscribeEntityID(ctx, "order", "o-123", "order-processors", handler)
```

### Queue Subscribe with Pattern

```go
pattern := pubsub.ChangePattern("acme", "*", "user", "*", "created")
sub, err := bus.QueueSubscribeChanges(ctx, pattern, "welcome-email", handler)
```

### Queue Subscribe for Events

```go
pattern := pubsub.EventPattern("acme", "engineering", "order", "placed")
sub, err := pubsub.QueueSubscribeEvent(ctx, bus, pattern, "fulfillment", func(ctx context.Context, env pubsub.Envelope, e OrderPlaced) {
    startFulfillment(e.OrderID)
})
```

## Domain Events

Typed messages carrying a serialized payload. Define your event types as plain Go structs:

```go
type OrderPlaced struct {
    OrderID    string  `json:"order_id"`
    CustomerID string  `json:"customer_id"`
    Amount     float64 `json:"amount"`
}
```

### Publish an Event

```go
err := pubsub.PublishEvent(ctx, bus, "order", "placed", OrderPlaced{
    OrderID:    "ord-456",
    CustomerID: "cust-789",
    Amount:     149.99,
})
// Publishes to: acme.engineering.event.order.placed
```

### Publish Multiple Events

```go
events := []OrderPlaced{
    {OrderID: "o-1", CustomerID: "c-1", Amount: 10.0},
    {OrderID: "o-2", CustomerID: "c-2", Amount: 20.0},
}
err := pubsub.PublishEvents(ctx, bus, "order", "placed", events)
```

### Subscribe to an Event

```go
pattern := pubsub.EventPattern("acme", "engineering", "order", "placed")
sub, err := pubsub.SubscribeEvent(ctx, bus, pattern, func(ctx context.Context, env pubsub.Envelope, e OrderPlaced) {
    fmt.Printf("Order %s placed for $%.2f (source: %s)\n", e.OrderID, e.Amount, env.Source)
})
defer sub.Unsubscribe()
```

### Subscribe to All Events in a Domain

```go
// All order events (placed, shipped, cancelled, ...)
pattern := pubsub.EventPattern("acme", "engineering", "order", ">")
sub, err := pubsub.SubscribeEvent(ctx, bus, pattern, func(ctx context.Context, env pubsub.Envelope, e OrderPlaced) {
    // Note: only OrderPlaced fields will be populated.
    // Other event types will deserialize with zero values.
})
```

### Subscribe to Multiple Event Patterns

```go
subs, err := pubsub.SubscribeManyEvents(ctx, bus, []string{
    pubsub.EventPattern("acme", "*", "order", "placed"),
    pubsub.EventPattern("acme", "*", "order", "shipped"),
}, func(ctx context.Context, env pubsub.Envelope, e OrderPlaced) {
    // Handle both placed and shipped events
})
```

## Envelope

Every message on the bus is wrapped in an `Envelope`:

```go
type Envelope struct {
    ID     string    `json:"id"`     // UUID v4 — for idempotency and dedup
    Type   string    `json:"type"`   // "change" or "event"
    Source string    `json:"source"` // originating service
    Time   time.Time `json:"time"`   // UTC timestamp
    Data   []byte    `json:"data"`   // JSON-encoded payload
}
```

The envelope is passed to every handler alongside the deserialized payload, giving consumers access to metadata for logging, tracing, and deduplication.

## Multi-Tenant Scoping

The `Bus` supports multi-tenant isolation through topic scoping:

```go
// Tenant-scoped bus
bus := pubsub.NewBus(ps, "my-service",
    pubsub.WithScope("acme", "engineering"),
)

// Unscoped bus (uses "_._" prefix)
bus := pubsub.NewBus(ps, "my-service")
```

### Scope Isolation Patterns

```go
// Platform monitoring: all changes across all tenants
pattern := pubsub.ChangePattern("*", "*", ">", "", "")

// Tenant admin: all changes within a tenant
pattern := pubsub.ChangePattern("acme", "*", ">", "", "")

// Service-level: specific entity in specific scope
pattern := pubsub.ChangePattern("acme", "engineering", "user", "*", "updated")
```

## Sharing Between Services

This module is designed to be a shared dependency between services. The shared contract is minimal:

- **`pubsub.PubSub`** — the transport interface.
- **`pubsub.Envelope`** — the wire format.
- **`pubsub.ChangeNotification`** — the change notification struct.
- **Topic conventions** — `<tenant>.<workspace>.change|event.<segments>`.

Domain event types (`OrderPlaced`, `UserSignedUp`, etc.) live in the owning service or a shared schema package — not in this module.

## Testing

### Conformance Suite

Every adapter is verified against a shared conformance test suite:

```go
import "github.com/laenen-partners/pubsub/pubsubtest"

func TestMyAdapter(t *testing.T) {
    ps := myadapter.New()
    pubsubtest.RunSuite(t, ps)
}
```

### Unit Testing with Channels

Use `chanpubsub` for fast, isolated unit tests with no external dependencies:

```go
func TestOrderWorkflow(t *testing.T) {
    ps := chanpubsub.New()
    bus := pubsub.NewBus(ps, "test", pubsub.WithScope("test", "test"))
    // ... test your handlers
}
```

## Design Decisions

See [ADR-001: Typed Messaging Layer](docs/adr/001-typed-messaging.md) for the full architectural decision record.
