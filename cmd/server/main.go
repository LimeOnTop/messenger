package main

import (
	"context"
	"flag"
	"log"
	"net/http"
	"time"

	"messenger2/internal/bus"
	"messenger2/internal/config"
	"messenger2/internal/entities"
	ih "messenger2/internal/http"
	"messenger2/internal/store"
	"messenger2/internal/ws"
)

func main() {
	cfgPath := flag.String("config", "config.yaml", "path to config.yaml")
	flag.Parse()

	// Load configuration from YAML file.
	cfg, err := config.Load(*cfgPath)
	if err != nil {
		log.Fatalf("failed to load config: %v", err)
	}

	// Initialize message hub and set replay configuration.
	hub := ws.NewHub()
	hub.SetHistoryReplay(cfg.History.ReplayCount)
	go hub.Run()

	mux := http.NewServeMux()
	ih.RegisterRoutes(mux, hub, cfg.HTTP.ReadBuffer, cfg.HTTP.WriteBuffer)

	srv := &http.Server{
		Addr:              cfg.HTTP.Addr,
		Handler:           logRequest(mux),
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       120 * time.Second,
	}

	// Optionally attach Redis store for message persistence and history replay.
	if cfg.Redis.Enabled {
		// Attach Redis store for message history
		st := store.NewRedisStore(cfg.Redis.Addr, cfg.Redis.Password, cfg.Redis.DB, cfg.Redis.ListKey, cfg.Redis.MaxLen)
		hub.AttachStore(st)
		log.Printf("redis enabled at %s", cfg.Redis.Addr)
	}

	// Optionally attach Kafka bus for cross-instance message distribution.
	if cfg.Kafka.Enabled {
		k := bus.NewKafkaBus(cfg.Kafka.Brokers, cfg.Kafka.Topic, cfg.Kafka.Group)
		hub.AttachKafka(k)
		// start consumer loop to rebroadcast consumed messages (idempotent)
		go func() {
			ctx := context.Background()
			if err := k.Consume(ctx, func(m entities.Message) {
				hub.Broadcast(entities.Message{Username: m.Username, Text: m.Text, Timestamp: m.Timestamp})
			}); err != nil {
				log.Printf("kafka consume stopped: %v", err)
			}
		}()
		log.Printf("kafka enabled: brokers=%v topic=%s group=%s", cfg.Kafka.Brokers, cfg.Kafka.Topic, cfg.Kafka.Group)
	}

	log.Printf("server listening on %s", cfg.HTTP.Addr)
	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Fatalf("server error: %v", err)
	}
}

func logRequest(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		next.ServeHTTP(w, r)
		dur := time.Since(start)
		log.Printf("%s %s %s", r.Method, r.URL.Path, dur)
	})
}

// helpers
