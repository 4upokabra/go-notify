package config

import (
	"testing"
	"time"
)

func TestDefaults(t *testing.T) {
	c, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if c.Workers != 8 || c.RetryMax != 10*time.Second || c.KafkaTopic != "events" {
		t.Fatalf("%+v", c)
	}
}

func TestOverridesAndErrors(t *testing.T) {
	t.Setenv("WORKERS", "3")
	t.Setenv("KAFKA_BROKERS", "a:9092,b:9092")
	t.Setenv("RETRY_BASE", "50ms")
	c, err := Load()
	if err != nil || c.Workers != 3 || len(c.KafkaBrokers) != 2 || c.RetryBase != 50*time.Millisecond {
		t.Fatalf("%+v %v", c, err)
	}
	t.Setenv("WORKERS", "lots")
	if _, err := Load(); err == nil {
		t.Fatal("want an error for WORKERS=lots")
	}
	t.Setenv("WORKERS", "0")
	if _, err := Load(); err == nil {
		t.Fatal("want an error for WORKERS=0")
	}
	t.Setenv("WORKERS", "2")
	t.Setenv("SEND_TIMEOUT", "soon")
	if _, err := Load(); err == nil {
		t.Fatal("want an error for SEND_TIMEOUT=soon")
	}
}
