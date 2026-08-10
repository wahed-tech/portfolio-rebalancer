// Package config reads all environment configuration in one place, so the
// storage and kafka packages take their settings as arguments instead of
// reaching for os.Getenv on their own.
package config

import "os"

type Config struct {
	Port          string
	ElasticURL    string
	KafkaBroker   string
	KafkaTopic    string
	KafkaDLQTopic string
	KafkaGroupID  string
}

// KafkaEnabled reports whether the async path is configured. When it is not,
// the API falls back to processing rebalances synchronously, which keeps local
// runs and tests usable without a broker.
func (c Config) KafkaEnabled() bool {
	return c.KafkaBroker != "" && c.KafkaTopic != ""
}

func Load() Config {
	c := Config{
		Port:          env("PORT", "8080"),
		ElasticURL:    env("ELASTICSEARCH_URL", "http://localhost:9200"),
		KafkaBroker:   os.Getenv("KAFKA_BROKER"),
		KafkaTopic:    os.Getenv("KAFKA_TOPIC"),
		KafkaDLQTopic: os.Getenv("KAFKA_DLQ_TOPIC"),
		KafkaGroupID:  env("KAFKA_GROUP_ID", "rebalance-workers"),
	}
	if c.KafkaDLQTopic == "" && c.KafkaTopic != "" {
		c.KafkaDLQTopic = c.KafkaTopic + ".dlq"
	}
	return c
}

func env(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
