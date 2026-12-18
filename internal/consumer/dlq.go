package consumer

import (
	"context"

	"github.com/segmentio/kafka-go"
)

// KafkaDLQ writes dead letters to a Kafka topic.
type KafkaDLQ struct {
	Writer *kafka.Writer
}

func NewKafkaDLQ(brokers []string, topic string) *KafkaDLQ {
	return &KafkaDLQ{Writer: &kafka.Writer{
		Addr:                   kafka.TCP(brokers...),
		Topic:                  topic,
		Balancer:               &kafka.Hash{},
		RequiredAcks:           kafka.RequireAll, // a dead letter must not be lost
		AllowAutoTopicCreation: true,
	}}
}

func (d *KafkaDLQ) Publish(ctx context.Context, key string, value []byte, headers map[string]string) error {
	msg := kafka.Message{Key: []byte(key), Value: value}
	for k, v := range headers {
		msg.Headers = append(msg.Headers, kafka.Header{Key: k, Value: []byte(v)})
	}
	return d.Writer.WriteMessages(ctx, msg)
}

func (d *KafkaDLQ) Close() error { return d.Writer.Close() }
