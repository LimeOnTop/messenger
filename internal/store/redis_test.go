package store

import (
	"context"
	"testing"
	"time"

	"messenger2/internal/entities"

	miniredis "github.com/alicebob/miniredis/v2"
)

func TestRedisStore_AddAndRecent(t *testing.T) {
	mr, err := miniredis.Run()
	if err != nil {
		t.Fatal(err)
	}
	defer mr.Close()

	s := NewRedisStore(mr.Addr(), "", 0, "chat:recent", 5)
	ctx := context.Background()

	// Add 6 messages, maxLen=5 ensures trimming
	for i := 0; i < 6; i++ {
		if err := s.Add(ctx, entities.Message{Username: "u", Text: "m", Timestamp: time.Now().UTC()}); err != nil {
			t.Fatalf("add: %v", err)
		}
	}

	msgs, err := s.Recent(ctx, 10)
	if err != nil {
		t.Fatalf("recent: %v", err)
	}
	if len(msgs) != 5 {
		t.Fatalf("expected 5 messages, got %d", len(msgs))
	}
}
