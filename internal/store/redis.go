package store

import (
	"context"
	"encoding/json"
	"time"

	"github.com/redis/go-redis/v9"
)

// Message is a persistable representation of a chat message.
type Message struct {
	Username  string    `json:"username"`
	Text      string    `json:"text"`
	Timestamp time.Time `json:"timestamp"`
}

// RedisStore persists and retrieves recent messages using a Redis list.
type RedisStore struct {
	client *redis.Client
	// key under which recent messages are stored as a list (newest right)
	listKey string
	maxLen  int64
}

// NewRedisStore constructs a RedisStore with the given connection and list settings.
func NewRedisStore(addr, password string, db int, listKey string, maxLen int64) *RedisStore {
	rdb := redis.NewClient(&redis.Options{Addr: addr, Password: password, DB: db})
	return &RedisStore{client: rdb, listKey: listKey, maxLen: maxLen}
}

// Add appends a message to the tail of the list and trims it to maxLen.
func (s *RedisStore) Add(ctx context.Context, m Message) error {
	b, err := json.Marshal(m)
	if err != nil {
		return err
	}
	pipe := s.client.TxPipeline()
	pipe.RPush(ctx, s.listKey, b)
	pipe.LTrim(ctx, s.listKey, -s.maxLen, -1)
	_, err = pipe.Exec(ctx)
	return err
}

// Recent fetches up to limit most recent messages (oldest to newest).
func (s *RedisStore) Recent(ctx context.Context, limit int64) ([]Message, error) {
	if limit <= 0 || limit > s.maxLen {
		limit = s.maxLen
	}
	vals, err := s.client.LRange(ctx, s.listKey, -limit, -1).Result()
	if err != nil {
		return nil, err
	}
	out := make([]Message, 0, len(vals))
	for _, v := range vals {
		var m Message
		if err := json.Unmarshal([]byte(v), &m); err == nil {
			out = append(out, m)
		}
	}
	return out, nil
}
