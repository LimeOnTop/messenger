package ws

import "time"

// ChatMessage represents a single chat message exchanged over WebSocket and persisted.
// It is serialized/deserialized as JSON to/from clients and message buses/stores.
type ChatMessage struct {
	Username  string    `json:"username"`
	Text      string    `json:"text"`
	Timestamp time.Time `json:"timestamp"`
}
