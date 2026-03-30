# ADR-001: Typed Messaging Layer with Scoped Change Notifications and Domain Events

## Status

Accepted

## Date

2026-03-20

## Context

The `pubsub` module provides a transport-agnostic `PubSub` interface operating on raw `[]byte` payloads with adapters for NATS, Redis, and in-process channels. As adoption grows across services, two recurring patterns have emerged:

1. **Change notifications** — lightweight signals that an entity was created, updated, or deleted. Consumers react by fetching current state from the owning service, avoiding stale-data propagation.
2. **Domain events** — richer messages carrying a serialized payload that captures what happened. Consumers process the event without additional round-trips.

Both patterns require:

- A consistent wire format (metadata, tracing context, idempotency keys).
- A topic convention that encodes scope (tenant, workspace), message category, and entity/domain information.
- Type-safe publish/subscribe helpers that reduce boilerplate and serialization bugs.
- Multi-tenant isolation at the topic level so that a single transport instance can serve multiple tenants and workspaces safely.

The raw `PubSub` interface should remain unchanged — it is a clean transport abstraction. The typed layer sits above it.

## Decision

### 1. Envelope as the Wire Format

Every message on the bus is wrapped in an `Envelope`:

```go
type Envelope struct {
    ID     string    `json:"id"`
    Type   string    `json:"type"`
    Source string    `json:"source"`
    Time   time.Time `json:"time"`
    Data   []byte    `json:"data,omitempty"`
}
```

- `ID` — UUID v4 for idempotency and deduplication.
- `Type` — message category (`"change"` or `"event"`).
- `Source` — originating service or component.
- `Time` — UTC timestamp of envelope creation.
- `Data` — JSON-encoded payload (change notification or domain event).

### 2. Topic Hierarchy with Tenant and Workspace Scoping

All topics are prefixed with `<tenant>.<workspace>` to enable multi-tenant isolation and cross-scope wildcard subscriptions:

```
<tenant>.<workspace>.change.<entity>.<entityID>.<action>
<tenant>.<workspace>.event.<domain>.<past-tense>
```

Examples:

| Topic | Description |
|---|---|
| `acme.engineering.change.user.550e8400.updated` | Specific user updated in a specific tenant/workspace |
| `acme.*.change.user.>` | All user changes across all workspaces for tenant "acme" |
| `*.*.change.user.*.deleted` | All user deletions across all tenants and workspaces |
| `acme.engineering.event.order.placed` | Order placed event in a specific scope |
| `*.*.event.order.>` | All order events globally |

### 3. Bus Struct with Scope Configuration

A `Bus` wraps a `PubSub` transport and is configured with a source identifier and an optional `Scope`:

```go
type Scope struct {
    Tenant    string
    Workspace string
}

bus := pubsub.NewBus(ps, "order-service", pubsub.WithScope("acme", "engineering"))
```

Scope can also be extracted from any `ScopeProvider` (e.g., `identity.Context`):

```go
type ScopeProvider interface {
    TenantID() string
    WorkspaceID() string
}

bus := pubsub.NewBus(ps, "order-service", pubsub.WithScopeFrom(identityCtx))
```

The `Bus` automatically prefixes all published topics with the configured scope and provides convenience methods for both change notifications and domain events.

### 4. Change Notifications

`ChangeNotification` is a lightweight struct:

```go
type ChangeNotification struct {
    Entity   string `json:"entity"`
    EntityID string `json:"entity_id"`
    Action   string `json:"action"`
}
```

Standard action constants are provided:

```go
ActionCreated, ActionUpdated, ActionDeleted, ActionArchived, ActionRestored
```

Bus methods (low-level):

- `PublishChange(ctx, ChangeNotification) error`
- `PublishChanges(ctx, []ChangeNotification) error`
- `SubscribeChanges(ctx, pattern, handler) (Subscription, error)`
- `SubscribeManyChanges(ctx, []pattern, handler) ([]Subscription, error)`

Convenience methods (standard CRUD):

- `NotifyCreated(ctx, entity, entityID) error`
- `NotifyUpdated(ctx, entity, entityID) error`
- `NotifyDeleted(ctx, entity, entityID) error`
- `NotifyArchived(ctx, entity, entityID) error`
- `NotifyRestored(ctx, entity, entityID) error`
- `NotifyManyCreated(ctx, entity, []entityID) error` (and Updated/Deleted/Archived/Restored variants)

Subscribe helpers for frontend auto-refresh patterns (SSE):

- `SubscribeEntity(ctx, entity, handler)` — all changes for an entity type (list views)
- `SubscribeEntityID(ctx, entity, entityID, handler)` — changes for a specific record (detail views)

Change notifications intentionally carry no domain data. Consumers query the source of truth if they need the current entity state.

### 5. Queue Subscribe (Competing Consumers)

The `PubSub` interface includes `QueueSubscribe(ctx, topic, group, handler)` for competing-consumer patterns. Only one member of a named group receives each message.

- **NATS** — uses native queue groups (`conn.QueueSubscribe`).
- **Redis** — falls back to regular `Subscribe` (Redis Pub/Sub has no queue group concept; use Redis Streams for true competing consumers).
- **Channels** — falls back to regular `Subscribe` (single-process, no queue isolation needed).

Bus-level convenience:

- `QueueSubscribeChanges(ctx, pattern, group, handler)`
- `QueueSubscribeEntity(ctx, entity, group, handler)`
- `QueueSubscribeEntityID(ctx, entity, entityID, group, handler)`
- `QueueSubscribeEvent[T](ctx, bus, pattern, group, handler)`

### 6. Domain Events via Generic Functions


Go does not allow type parameters on methods. Domain event helpers are therefore package-level generic functions:

```go
PublishEvent[T any](ctx, bus, topic, T) error
PublishEvents[T any](ctx, bus, topic, []T) error
SubscribeEvent[T any](ctx, bus, topic, handler) (Subscription, error)
SubscribeManyEvents[T any](ctx, bus, []topic, handler) ([]Subscription, error)
```

The constraint is `any` rather than a custom interface. This follows the Go standard library pattern (`encoding/json` operates on `any`) and avoids limiting adoption. Runtime serialization errors surface at publish/subscribe time.

### 7. JSON as the Default Codec

JSON is the initial and only serialization format. A pluggable `Codec` interface is not introduced at this stage to avoid premature abstraction. When Protocol Buffers or another format is needed, the marshaling logic in the `Bus` helpers can be swapped or extended.

## Consequences

### Positive

- **Consistent metadata**: Every message carries ID, source, timestamp — enabling deduplication, tracing, and auditing.
- **Multi-tenant isolation**: Topic scoping prevents cross-tenant leakage. Wildcards enable cross-tenant monitoring for platform-level consumers.
- **Fine-grained subscriptions**: The topic hierarchy supports subscriptions at any granularity — from a specific entity ID to all changes globally.
- **Transport independence**: The `PubSub` interface and adapters are unchanged. The typed layer is purely additive.
- **Type safety**: Generic functions eliminate manual JSON marshal/unmarshal at call sites.

### Negative

- **Generic functions, not methods**: `PublishEvent[T]` and `SubscribeEvent[T]` are top-level functions taking `*Bus` as the first argument. This is a Go language limitation, not a design choice.
- **Silent deserialization failures**: Malformed messages are dropped silently. An `OnError` callback should be added in a follow-up iteration.
- **Single codec**: JSON-only. Adding protocol buffers later will require a breaking change to the `Bus` API or a codec option.

### Risks

- **Type mismatch on wildcard subscriptions**: `SubscribeManyEvents[T]` with a broad wildcard may receive messages whose payload does not match `T`. Go's `json.Unmarshal` will produce zero-valued fields rather than error. Consumers should validate critical fields.
- **Scope misconfiguration**: Publishing without a scope or with incorrect scope can lead to orphaned messages. The `Bus` uses `"_"` as the default segment for unconfigured scope components, making these messages visible but clearly scoped.

## Alternatives Considered

### A. Extend the PubSub interface with typed methods

Rejected. This would force every adapter to implement serialization logic, coupling transport to wire format.

### B. Use a Codec interface from the start

Rejected. YAGNI. JSON covers all current use cases. Adding a `Codec` interface increases API surface without current benefit.

### C. Scope as metadata in the envelope, not in the topic

Rejected. Topic-level scoping enables transport-level filtering (e.g., NATS subject permissions, Redis key patterns) without deserializing the message. This is critical for performance and security in multi-tenant deployments.
