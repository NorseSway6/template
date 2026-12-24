package kafka

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/NorseSway6/template.git/internal/domain/trip"
)

const tripCompletedEventType = "trip.completed"

// mesageWriter представляет интерфейс для записи сообщений в Kafka.
type messageWriter interface {
	WriteMessages(ctx context.Context, messages ...kafka.Message) error
	Close() error
}

// TripCompletedProducer представляет продюсер событий завершения поездки в Kafka.
type TripCompletedProducer struct {
	writer   messageWriter
	topic    string
	now      func() time.Time
	duration metric.Float64Histogram
}

// tripCompletedEvent представляет структуру события завершения поездки.
type tripCompletedEvent struct {
	EventID    string `json:"event_id"`
	EventType  string `json:"event_type"`
	TripID     string `json:"trip_id"`
	UserID     string `json:"user_id"`
	DriverID   string `json:"driver_id"`
	Price      int64  `json:"price"`
	StartedAt  string `json:"started_at"`
	FinishedAt string `json:"finished_at"`
	OccurredAt string `json:"occurred_at"`
}

// NewTripCompletedProducer создает новый экземпляр продюсера с указанными брокерами и топиком.
func NewTripCompletedProducer(brokers, topic string) (*TripCompletedProducer, error) {
	addresses := strings.Split(brokers, ",")
	if len(addresses) == 0 || strings.TrimSpace(addresses[0]) == "" {
		return nil, fmt.Errorf("kafka broker addresses are required")
	}
	for i := range addresses {
		addresses[i] = strings.TrimSpace(addresses[i])
		if addresses[i] == "" {
			return nil, fmt.Errorf("kafka broker address %d is empty", i)
		}
	}
	if strings.TrimSpace(topic) == "" {
		return nil, fmt.Errorf("trip events topic is required")
	}
	duration, err := newPublishDurationMetric()
	if err != nil {
		return nil, fmt.Errorf("create Kafka publish duration metric: %w", err)
	}

	return &TripCompletedProducer{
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

// PublishTripCompleted публикует событие завершения поездки в Kafka.
func (p *TripCompletedProducer) PublishTripCompleted(ctx context.Context, finishedTrip *trip.Trip) error {
	if finishedTrip == nil {
		return fmt.Errorf("trip completed event requires a trip")
	}
	if finishedTrip.FinishedAt == nil {
		return fmt.Errorf("trip completed event requires finished_at")
	}

	eventID := uuid.NewString()
	event := tripCompletedEvent{
		EventID:    eventID,
		EventType:  tripCompletedEventType,
		TripID:     finishedTrip.ID,
		UserID:     finishedTrip.UserID,
		DriverID:   finishedTrip.DriverID,
		Price:      finishedTrip.Price,
		StartedAt:  finishedTrip.StartedAt.UTC().Format(time.RFC3339Nano),
		FinishedAt: finishedTrip.FinishedAt.UTC().Format(time.RFC3339Nano),
		OccurredAt: p.now().UTC().Format(time.RFC3339Nano),
	}
	value, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("marshal trip completed event: %w", err)
	}

	publishCtx, span := startPublishSpan(ctx, p.topic)
	defer func() { endPublishSpan(span, err) }()
	headers := []kafka.Header{
		{Key: "event_type", Value: []byte(tripCompletedEventType)},
		{Key: "event_id", Value: []byte(eventID)},
		{Key: "content-type", Value: []byte("application/json")},
	}
	headers = injectTraceHeaders(publishCtx, headers)
	startedAt := time.Now()
	err = p.writer.WriteMessages(publishCtx, kafka.Message{
		Topic:   p.topic,
		Key:     []byte(finishedTrip.ID),
		Value:   value,
		Headers: headers,
	})
	result := "success"
	if err != nil {
		result = "error"
	}
	recordPublishDuration(
		p.duration, publishCtx, time.Since(startedAt), p.topic, result,
		attribute.String("event_type", tripCompletedEventType),
	)
	if err != nil {
		return fmt.Errorf("write trip completed event to Kafka: %w", err)
	}
	return nil
}

// Close закрывает продюсер Kafka.
func (p *TripCompletedProducer) Close() error {
	if err := p.writer.Close(); err != nil {
		return fmt.Errorf("close trip events Kafka producer: %w", err)
	}
	return nil
}
