package entities

import "time"

// Message represents a chat message in the domain layer.
// It is shared across transport (WS), persistence (Redis) and bus (Kafka).
type Message struct {
	Username  string    `json:"username"`
	Text      string    `json:"text"`
	Timestamp time.Time `json:"timestamp"`
}
