package ws

import (
	"context"
	"encoding/json"
	"time"

	"messenger2/internal/bus"
	"messenger2/internal/entities"
	"messenger2/internal/store"
)

// Hub maintains active WebSocket clients and orchestrates message broadcast.
// It optionally persists messages to Redis and publishes them to Kafka.
type Hub struct {
	// Registered clients.
	clients map[*Client]bool

	// Inbound messages from the clients.
	broadcast chan entities.Message

	// Register requests from the clients.
	register chan *Client

	// Unregister requests from clients.
	unregister chan *Client

	// Optional persistent store for recent messages.
	msgStore *store.RedisStore

	// Optional Kafka bus for cross-instance broadcasting.
	kafka *bus.KafkaBus

	// How many recent messages to replay from store on new connection.
	historyReplay int64
}

// NewHub creates a new Hub instance with default buffer sizes.
func NewHub() *Hub {
	return &Hub{
		broadcast:     make(chan entities.Message, 256),
		register:      make(chan *Client, 64),
		unregister:    make(chan *Client, 64),
		clients:       make(map[*Client]bool),
		historyReplay: 50,
	}
}

// Run starts the hub event loop handling client registration, unregistration,
// and broadcasting incoming messages.
func (h *Hub) Run() {
	for {
		select {
		case client := <-h.register:
			h.clients[client] = true
			// send recent history if store configured
			if h.msgStore != nil {
				ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				history, err := h.msgStore.Recent(ctx, h.historyReplay)
				cancel()
				if err == nil {
					for _, m := range history {
						b, _ := json.Marshal(entities.Message{Username: m.Username, Text: m.Text, Timestamp: m.Timestamp})
						select {
						case client.send <- b:
						default:
						}
					}
				}
			}
		case client := <-h.unregister:
			if _, ok := h.clients[client]; ok {
				delete(h.clients, client)
				close(client.send)
			}
		case message := <-h.broadcast:
			// Persist to store if configured.
			if h.msgStore != nil {
				ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
				_ = h.msgStore.Add(ctx, entities.Message{Username: message.Username, Text: message.Text, Timestamp: message.Timestamp})
				cancel()
			}
			// Publish to Kafka if configured.
			if h.kafka != nil {
				ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				_ = h.kafka.Publish(ctx, entities.Message{Username: message.Username, Text: message.Text, Timestamp: message.Timestamp})
				cancel()
			}
			b, _ := json.Marshal(message)
			for client := range h.clients {
				select {
				case client.send <- b:
				default:
					// If client's send buffer is full, assume it's stuck and drop it.
					close(client.send)
					delete(h.clients, client)
				}
			}
		}
	}
}

// AttachStore assigns a Redis-backed store for message persistence.
func (h *Hub) AttachStore(s *store.RedisStore) { h.msgStore = s }

// AttachKafka assigns a Kafka bus for cross-instance message distribution.
func (h *Hub) AttachKafka(k *bus.KafkaBus) { h.kafka = k }

// Broadcast allows external producers (e.g., Kafka consumer) to feed messages into the hub.
func (h *Hub) Broadcast(m entities.Message) {
	h.broadcast <- m
}

// SetHistoryReplay configures how many recent messages are replayed to new clients.
func (h *Hub) SetHistoryReplay(n int64) {
	if n > 0 {
		h.historyReplay = n
	}
}
