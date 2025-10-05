package config

import (
	"io/ioutil"
	"path/filepath"

	"gopkg.in/yaml.v3"
)

// HTTP contains HTTP server settings.
type HTTP struct {
	Addr        string `yaml:"addr"`
	ReadBuffer  int    `yaml:"readBuffer"`
	WriteBuffer int    `yaml:"writeBuffer"`
}

// Redis config toggles Redis and sets connection and storage details.
type Redis struct {
	Enabled  bool   `yaml:"enabled"`
	Addr     string `yaml:"addr"`
	Password string `yaml:"password"`
	DB       int    `yaml:"db"`
	ListKey  string `yaml:"listKey"`
	MaxLen   int64  `yaml:"maxLen"`
}

// Kafka config toggles Kafka and sets topic/group and brokers.
type Kafka struct {
	Enabled bool     `yaml:"enabled"`
	Brokers []string `yaml:"brokers"`
	Topic   string   `yaml:"topic"`
	Group   string   `yaml:"group"`
}

// History defines how many messages to replay to new WebSocket clients.
type History struct {
	ReplayCount int64 `yaml:"replayCount"`
}

// Config is the top-level YAML configuration model.
type Config struct {
	HTTP    HTTP    `yaml:"http"`
	Redis   Redis   `yaml:"redis"`
	Kafka   Kafka   `yaml:"kafka"`
	History History `yaml:"history"`
}

// Load reads a YAML config file from disk into a Config struct.
func Load(path string) (Config, error) {
	var cfg Config
	abs, err := filepath.Abs(path)
	if err != nil {
		return cfg, err
	}
	b, err := ioutil.ReadFile(abs)
	if err != nil {
		return cfg, err
	}
	if err := yaml.Unmarshal(b, &cfg); err != nil {
		return cfg, err
	}
	return cfg, nil
}
