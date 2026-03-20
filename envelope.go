package pubsub

import "time"

// Standard change notification actions.
const (
	ActionCreated  = "created"
	ActionUpdated  = "updated"
	ActionDeleted  = "deleted"
	ActionArchived = "archived"
	ActionRestored = "restored"
)

// Envelope is the standard wire format for all messages on the Bus.
// Every published message — whether a change notification or a domain
// event — is wrapped in an Envelope before being serialized to the
// underlying PubSub transport.
type Envelope struct {
	ID     string    `json:"id"`
	Type   string    `json:"type"`
	Source string    `json:"source"`
	Time   time.Time `json:"time"`
	Data   []byte    `json:"data,omitempty"`
}

// ChangeNotification is a lightweight signal that an entity was mutated.
// It intentionally carries no domain data — consumers should query the
// owning service for the current entity state.
type ChangeNotification struct {
	Entity   string `json:"entity"`
	EntityID string `json:"entity_id"`
	Action   string `json:"action"`
}
