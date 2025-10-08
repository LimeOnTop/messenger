package ws

import (
	"encoding/json"
	"testing"
	"time"

	"messenger2/internal/entities"
)

// Test that broadcasting enqueues JSON to connected clients.
func TestHubBroadcastToClient(t *testing.T) {
	hub := NewHub()
	go func() { hub.Run() }()

	// Create a fake client with a buffered send channel.
	c := &Client{hub: hub, send: make(chan []byte, 10)}
	hub.register <- c

	msg := entities.Message{Username: "u", Text: "hello", Timestamp: time.Now().UTC()}
	hub.Broadcast(msg)

	select {
	case b := <-c.send:
		var got entities.Message
		if err := json.Unmarshal(b, &got); err != nil {
			t.Fatalf("unmarshal: %v", err)
		}
		if got.Username != msg.Username || got.Text != msg.Text {
			t.Fatalf("unexpected message: %+v", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting for broadcast")
	}
}

