package config

import "testing"

func TestLoadDefaults(t *testing.T) {
	cfg := Load()

	if cfg.Port != "8080" {
		t.Errorf("Port = %q, want the 8080 default", cfg.Port)
	}
	if cfg.KafkaGroupID != "rebalance-workers" {
		t.Errorf("KafkaGroupID = %q, want the default group", cfg.KafkaGroupID)
	}
	// Without a broker the service must fall back to processing inline rather
	// than pretending the async path exists.
	if cfg.KafkaEnabled() {
		t.Error("KafkaEnabled() = true with no broker configured")
	}
}

func TestDLQTopicDerivedFromTopic(t *testing.T) {
	t.Setenv("KAFKA_BROKER", "kafka:9092")
	t.Setenv("KAFKA_TOPIC", "rebalance")

	cfg := Load()
	if !cfg.KafkaEnabled() {
		t.Fatal("KafkaEnabled() = false with a broker and topic set")
	}
	if cfg.KafkaDLQTopic != "rebalance.dlq" {
		t.Errorf("KafkaDLQTopic = %q, want it derived as rebalance.dlq", cfg.KafkaDLQTopic)
	}
}

func TestDLQTopicOverride(t *testing.T) {
	t.Setenv("KAFKA_TOPIC", "rebalance")
	t.Setenv("KAFKA_DLQ_TOPIC", "parked-events")

	if got := Load().KafkaDLQTopic; got != "parked-events" {
		t.Errorf("KafkaDLQTopic = %q, want the explicit override", got)
	}
}

// A broker with no topic is a half-configured deployment, not a working one.
func TestKafkaEnabledNeedsBothBrokerAndTopic(t *testing.T) {
	t.Setenv("KAFKA_BROKER", "kafka:9092")

	if Load().KafkaEnabled() {
		t.Error("KafkaEnabled() = true with a broker but no topic")
	}
}
