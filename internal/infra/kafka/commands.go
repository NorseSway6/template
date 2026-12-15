package kafka

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// DeadLetterProducer представляет продюсер для отправки сообщений в DLQ.
type DeadLetterProducer struct {
	writer   messageWriter
	topic    string
	now      func() time.Time
	duration metric.Float64Histogram
}

// NewCommandReader создает reader для чтения команд из Kafka с начальным offset первого сообщения.
func NewCommandReader(brokers, topic, group string) (*CommandReader, error) {
	return NewCommandReaderWithStartOffset(brokers, topic, group, kafka.FirstOffset)
}

// NewCommandReaderWithStartOffset создает reader команд с заданным начальным offset.
func NewCommandReaderWithStartOffset(brokers, topic, group string, startOffset int64) (*CommandReader, error) {
	addresses, err := parseBrokers(brokers)
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(topic) == "" {
		return nil, fmt.Errorf("trip commands topic is required")
	}
	if strings.TrimSpace(group) == "" {
		return nil, fmt.Errorf("trip commands consumer group is required")
	}
	if startOffset != kafka.FirstOffset && startOffset != kafka.LastOffset {
		return nil, fmt.Errorf("trip commands start offset must be FirstOffset or LastOffset")
	}

	return &CommandReader{
		reader: kafka.NewReader(kafka.ReaderConfig{
			Brokers:                addresses,
			GroupID:                group,
			Topic:                  topic,
			StartOffset:            startOffset,
			CommitInterval:         0,
			WatchPartitionChanges:  true,
			PartitionWatchInterval: 5 * time.Second,
			QueueCapacity:          32,
			MinBytes:               1,
			MaxBytes:               10_000_000,
		}),
		client:      &kafka.Client{Addr: kafka.TCP(addresses...), Timeout: commandLagQueryTimeout},
		topic:       topic,
		groupID:     group,
		startOffset: startOffset,
	}, nil
}

// NewDeadLetterProducer создает новый DeadLetterProducer для отправки сообщений в DLQ.
func NewDeadLetterProducer(brokers, topic string) (*DeadLetterProducer, error) {
	addresses, err := parseBrokers(brokers)
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(topic) == "" {
		return nil, fmt.Errorf("trip commands DLQ topic is required")
	}
	duration, err := newPublishDurationMetric()
	if err != nil {
		return nil, fmt.Errorf("create Kafka publish duration metric: %w", err)
	}

	return &DeadLetterProducer{
		writer: &kafka.Writer{
			Addr:         kafka.TCP(addresses...),
			Balancer:     &kafka.Hash{},
			RequiredAcks: kafka.RequireAll,
		},
		topic:    topic,
		now:      time.Now,
		duration: duration,
	}, nil
}

// Publish отправляет сообщение в DLQ с указанием причины и ошибки.
func (p *DeadLetterProducer) Publish(ctx context.Context, original kafka.Message, reason string, cause error) error {
	message := kafka.Message{
		Topic:   p.topic,
		Key:     original.Key,
		Value:   original.Value,
		Time:    original.Time,
		Headers: append([]kafka.Header(nil), original.Headers...),
	}
	message.Headers = append(message.Headers,
		kafka.Header{Key: "dlq.reason", Value: []byte(reason)},
		kafka.Header{Key: "dlq.error", Value: []byte(cause.Error())},
		kafka.Header{Key: "dlq.original_topic", Value: []byte(original.Topic)},
		kafka.Header{Key: "dlq.original_partition", Value: []byte(fmt.Sprint(original.Partition))},
		kafka.Header{Key: "dlq.original_offset", Value: []byte(fmt.Sprint(original.Offset))},
		kafka.Header{Key: "dlq.occurred_at", Value: []byte(p.now().UTC().Format(time.RFC3339Nano))},
	)
	publishCtx, span := startPublishSpan(ctx, p.topic)
	var publishErr error
	defer func() { endPublishSpan(span, publishErr) }()
	message.Headers = injectTraceHeaders(publishCtx, message.Headers)
	startedAt := time.Now()
	publishErr = p.writer.WriteMessages(publishCtx, message)
	result := "success"
	if publishErr != nil {
		result = "error"
	}
	recordPublishDuration(
		p.duration, publishCtx, time.Since(startedAt), p.topic, result,
		attribute.String("message_type", "trip.command.dlq"),
	)
	if publishErr != nil {
		return fmt.Errorf("write command to DLQ: %w", publishErr)
	}
	return nil
}

// Close закрывает продюсер DLQ.
func (p *DeadLetterProducer) Close() error {
	if err := p.writer.Close(); err != nil {
		return fmt.Errorf("close commands DLQ producer: %w", err)
	}
	return nil
}

// parseBrokers разбивает строку с адресами брокеров на срез и проверяет их корректность.
func parseBrokers(brokers string) ([]string, error) {
	addresses := strings.Split(brokers, ",")
	if strings.TrimSpace(addresses[0]) == "" {
		return nil, fmt.Errorf("kafka broker addresses are required")
	}
	for i := range addresses {
		addresses[i] = strings.TrimSpace(addresses[i])
		if addresses[i] == "" {
			return nil, fmt.Errorf("kafka broker address %d is empty", i)
		}
	}
	return addresses, nil
}
