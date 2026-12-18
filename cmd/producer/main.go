// producer publishes demo events to Kafka, in the format event-ingest uses.
//
//	go run ./cmd/producer -n 1000 -videos 50
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"math/rand/v2"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"

	"github.com/4upokabra/go-notify/internal/domain"
)

type carrier map[string]string

func (c carrier) Get(k string) string { return c[k] }
func (c carrier) Set(k, v string)     { c[k] = v }
func (c carrier) Keys() []string {
	keys := make([]string, 0, len(c))
	for k := range c {
		keys = append(keys, k)
	}
	return keys
}

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	brokers := flag.String("brokers", "localhost:9092", "comma-separated Kafka brokers")
	topic := flag.String("topic", "events", "topic")
	n := flag.Int("n", 100, "events to send")
	videos := flag.Int("videos", 20, "distinct video ids (video_0 .. video_N-1)")
	flag.Parse()

	otel.SetTextMapPropagator(propagation.TraceContext{})
	writer := &kafka.Writer{
		Addr:                   kafka.TCP(strings.Split(*brokers, ",")...),
		Topic:                  *topic,
		Balancer:               &kafka.Hash{}, // key = video id: one video's events keep their order
		AllowAutoTopicCreation: true,
		BatchTimeout:           10 * time.Millisecond,
	}
	defer writer.Close()

	ctx := context.Background()
	batch := make([]kafka.Message, 0, *n)
	for range *n {
		ev := domain.Event{
			EventID:   uuid.NewString(),
			EventType: []string{"view", "view", "view", "click"}[rand.IntN(4)], //nolint:gosec // demo data
			Source:    "producer",
			VideoID:   fmt.Sprintf("video_%d", rand.IntN(*videos)), //nolint:gosec // demo data
			TS:        time.Now().UTC(),
		}
		value, _ := json.Marshal(ev)
		headers := carrier{}
		otel.GetTextMapPropagator().Inject(ctx, headers)
		msg := kafka.Message{Key: []byte(ev.VideoID), Value: value}
		for k, v := range headers {
			msg.Headers = append(msg.Headers, kafka.Header{Key: k, Value: []byte(v)})
		}
		batch = append(batch, msg)
	}
	// Right after the topic is auto-created, leaders are not elected yet and the
	// first write fails with "Unknown Topic Or Partition": retry for a while.
	var err error
	for attempt := 1; attempt <= 15; attempt++ {
		if err = writer.WriteMessages(ctx, batch...); err == nil {
			break
		}
		log.Printf("write failed (attempt %d): %v", attempt, err)
		time.Sleep(time.Second)
	}
	if err != nil {
		return err
	}
	log.Printf("sent %d events to %s", *n, *topic)
	return nil
}
