package bus

import (
	"context"
	"encoding/json"
	"log"
	"time"

	"github.com/segmentio/kafka-go"
)

// ChatMessage mirrors the chat payload flowing through Kafka.
type ChatMessage struct {
	Username  string    `json:"username"`
	Text      string    `json:"text"`
	Timestamp time.Time `json:"timestamp"`
}

// KafkaBus publishes and consumes chat messages from a Kafka topic.
type KafkaBus struct {
	writer *kafka.Writer
	reader *kafka.Reader
}

// NewKafkaBus creates a bus with a writer and optionally a consumer group reader.
func NewKafkaBus(brokers []string, topic, groupID string) *KafkaBus {
	kb := &KafkaBus{}
	kb.writer = &kafka.Writer{
		Addr:         kafka.TCP(brokers...),
		Topic:        topic,
		RequiredAcks: kafka.RequireOne,
		Balancer:     &kafka.LeastBytes{},
	}
	if groupID != "" {
		kb.reader = kafka.NewReader(kafka.ReaderConfig{
			Brokers:     brokers,
			GroupID:     groupID,
			Topic:       topic,
			StartOffset: kafka.LastOffset,
			MinBytes:    1,
			MaxBytes:    10e6,
		})
	}
	return kb
}

// Publish sends a message to the topic.
func (k *KafkaBus) Publish(ctx context.Context, msg ChatMessage) error {
	b, err := json.Marshal(msg)
	if err != nil {
		return err
	}
	return k.writer.WriteMessages(ctx, kafka.Message{Value: b})
}

// Consume runs a loop and passes each consumed message to handler.
func (k *KafkaBus) Consume(ctx context.Context, handler func(ChatMessage)) error {
	if k.reader == nil {
		return nil
	}
	for {
		m, err := k.reader.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			log.Printf("kafka fetch error: %v", err)
			time.Sleep(time.Second)
			continue
		}
		var cm ChatMessage
		if err := json.Unmarshal(m.Value, &cm); err == nil {
			handler(cm)
		}
		if err := k.reader.CommitMessages(context.Background(), m); err != nil {
			log.Printf("kafka commit error: %v", err)
		}
	}
}

// Close closes the underlying reader and writer.
func (k *KafkaBus) Close() error {
	var err error
	if k.reader != nil {
		if e := k.reader.Close(); e != nil {
			err = e
		}
	}
	if k.writer != nil {
		if e := k.writer.Close(); e != nil {
			err = e
		}
	}
	return err
}
