package config

import (
	"os"
	"testing"
)

func TestLoad(t *testing.T) {
	data := []byte("http:\n  addr: \"127.0.0.1:9999\"\n  readBuffer: 1\n  writeBuffer: 2\nredis:\n  enabled: false\n  addr: \"127.0.0.1:6379\"\n  password: \"\"\n  db: 0\n  listKey: \"chat:recent\"\n  maxLen: 100\nkafka:\n  enabled: false\n  brokers: [\"localhost:9092\"]\n  topic: \"chat\"\n  group: \"g\"\nhistory:\n  replayCount: 10\n")
	f, err := os.CreateTemp("", "cfg-*.yaml")
	if err != nil {
		t.Fatal(err)
	}
	defer os.Remove(f.Name())
	if _, err := f.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	cfg, err := Load(f.Name())
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if cfg.HTTP.Addr != "127.0.0.1:9999" || cfg.History.ReplayCount != 10 {
		t.Fatalf("unexpected cfg: %+v", cfg)
	}
}

