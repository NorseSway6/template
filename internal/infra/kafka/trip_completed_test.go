package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"

	"github.com/NorseSway6/template.git/internal/domain/trip"
)

const (
	testTripEventsTopic = "trip.events.v1"
	testCommandsTopic   = "trip.commands.v1"
	testTripID          = "trip-123"
)

func testPublishDuration(t *testing.T) metric.Float64Histogram {
	t.Helper()
	histogram, err := newPublishDurationMetric()
	if err != nil {
		t.Fatalf("newPublishDurationMetric() error = %v", err)
	}
	return histogram
}

type testMessageWriter struct {
	messages []kafka.Message
	err      error
	closed   bool
}

func (w *testMessageWriter) WriteMessages(_ context.Context, messages ...kafka.Message) error {
	w.messages = append(w.messages, messages...)
	return w.err
}

func (w *testMessageWriter) Close() error {
	w.closed = true
	return nil
}

func TestPublishTripCompletedWritesExpectedMessage(t *testing.T) {
	startedAt := time.Date(2026, 8, 24, 12, 0, 0, 0, time.FixedZone("local", 3*60*60))
	finishedAt := time.Date(2026, 8, 24, 12, 18, 0, 0, time.FixedZone("local", 3*60*60))
	occurredAt := time.Date(2026, 8, 24, 12, 19, 0, 0, time.FixedZone("local", 3*60*60))
	writer := &testMessageWriter{}
	producer := &TripCompletedProducer{
		writer:   writer,
		topic:    testTripEventsTopic,
		now:      func() time.Time { return occurredAt },
		duration: testPublishDuration(t),
	}

	err := producer.PublishTripCompleted(context.Background(), &trip.Trip{
		ID:         testTripID,
		UserID:     "user-456",
		DriverID:   "driver-789",
		Price:      1450,
		StartedAt:  startedAt,
		FinishedAt: &finishedAt,
	})
	if err != nil {
		t.Fatalf("PublishTripCompleted() error = %v", err)
	}
	if len(writer.messages) != 1 {
		t.Fatalf("messages count = %d, want 1", len(writer.messages))
	}

	message := writer.messages[0]
	if message.Topic != testTripEventsTopic {
		t.Errorf("topic = %q, want %s", message.Topic, testTripEventsTopic)
	}
	if string(message.Key) != testTripID {
		t.Errorf("key = %q, want %s", message.Key, testTripID)
	}

	var event map[string]any
	if err := json.Unmarshal(message.Value, &event); err != nil {
		t.Fatalf("decode event JSON: %v", err)
	}
	if event["event_type"] != tripCompletedEventType {
		t.Errorf("event_type = %v, want %q", event["event_type"], tripCompletedEventType)
	}
	if event["trip_id"] != testTripID || event["user_id"] != "user-456" || event["driver_id"] != "driver-789" {
		t.Errorf("event participants = %#v", event)
	}
	if event["price"] != float64(1450) {
		t.Errorf("price = %v, want 1450", event["price"])
	}
	for field, want := range map[string]string{
		"started_at":  startedAt.UTC().Format(time.RFC3339),
		"finished_at": finishedAt.UTC().Format(time.RFC3339),
		"occurred_at": occurredAt.UTC().Format(time.RFC3339),
	} {
		if got, ok := event[field].(string); !ok || got != want {
			t.Errorf("%s = %v, want %q", field, event[field], want)
		}
	}

	eventID, ok := event["event_id"].(string)
	if !ok {
		t.Fatalf("event_id = %v, want UUID string", event["event_id"])
	}
	if _, err := uuid.Parse(eventID); err != nil {
		t.Fatalf("event_id = %q, want UUID: %v", eventID, err)
	}

	headers := make(map[string]string, len(message.Headers))
	for _, header := range message.Headers {
		headers[header.Key] = string(header.Value)
	}
	if headers["event_type"] != tripCompletedEventType {
		t.Errorf("event_type header = %q", headers["event_type"])
	}
	if headers["event_id"] != eventID {
		t.Errorf("event_id header = %q, body = %q", headers["event_id"], eventID)
	}
	if headers["content-type"] != "application/json" {
		t.Errorf("content-type header = %q, want application/json", headers["content-type"])
	}
}

func TestPublishTripCompletedRecordsDurationWithEventType(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	previousProvider := otel.GetMeterProvider()
	otel.SetMeterProvider(provider)
	t.Cleanup(func() {
		otel.SetMeterProvider(previousProvider)
		_ = provider.Shutdown(context.Background())
	})

	writer := &testMessageWriter{}
	producer := &TripCompletedProducer{
		writer: writer, topic: testTripEventsTopic, now: time.Now, duration: testPublishDuration(t),
	}
	finishedAt := time.Now()
	if err := producer.PublishTripCompleted(context.Background(), &trip.Trip{
		ID: testTripID, StartedAt: finishedAt, FinishedAt: &finishedAt,
	}); err != nil {
		t.Fatalf("PublishTripCompleted() error = %v", err)
	}

	var data metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &data); err != nil {
		t.Fatalf("Collect() error = %v", err)
	}
	for _, scope := range data.ScopeMetrics {
		for _, instrument := range scope.Metrics {
			if instrument.Name != "tripgo.kafka.publish.duration" {
				continue
			}
			histogram, ok := instrument.Data.(metricdata.Histogram[float64])
			if !ok {
				t.Fatalf("metric data = %T, want float64 histogram", instrument.Data)
			}
			if len(histogram.DataPoints) != 1 {
				t.Fatalf("data points = %d, want 1", len(histogram.DataPoints))
			}
			point := histogram.DataPoints[0]
			if got, _ := point.Attributes.Value(attribute.Key("event_type")); got.AsString() != tripCompletedEventType {
				t.Errorf("event_type attribute = %q, want %q", got.AsString(), tripCompletedEventType)
			}
			if got, _ := point.Attributes.Value(attribute.Key("result")); got.AsString() != "success" {
				t.Errorf("result attribute = %q, want success", got.AsString())
			}
			return
		}
	}
	t.Fatal("Kafka publish duration metric was not recorded")
}

func TestPublishTripCompletedPropagatesW3CTraceContext(t *testing.T) {
	previousProvider := otel.GetTracerProvider()
	previousPropagator := otel.GetTextMapPropagator()
	provider := sdktrace.NewTracerProvider()
	otel.SetTracerProvider(provider)
	otel.SetTextMapPropagator(propagation.TraceContext{})
	t.Cleanup(func() {
		otel.SetTracerProvider(previousProvider)
		otel.SetTextMapPropagator(previousPropagator)
		_ = provider.Shutdown(context.Background())
	})

	parent := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    trace.TraceID{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16},
		SpanID:     trace.SpanID{1, 2, 3, 4, 5, 6, 7, 8},
		TraceFlags: trace.FlagsSampled,
		Remote:     true,
	})
	parentCtx := trace.ContextWithRemoteSpanContext(context.Background(), parent)
	writer := &testMessageWriter{}
	producer := &TripCompletedProducer{
		writer: writer, topic: testTripEventsTopic, now: time.Now, duration: testPublishDuration(t),
	}
	finishedAt := time.Now()
	if err := producer.PublishTripCompleted(parentCtx, &trip.Trip{
		ID: testTripID, StartedAt: finishedAt, FinishedAt: &finishedAt,
	}); err != nil {
		t.Fatalf("PublishTripCompleted() error = %v", err)
	}

	carrier := propagation.MapCarrier{}
	for _, header := range writer.messages[0].Headers {
		carrier[header.Key] = string(header.Value)
	}
	extracted := trace.SpanContextFromContext(otel.GetTextMapPropagator().Extract(context.Background(), carrier))
	if !extracted.IsValid() {
		t.Fatal("published Kafka message has no valid W3C trace context")
	}
	if extracted.TraceID() != parent.TraceID() {
		t.Errorf("published trace ID = %s, want parent trace ID %s", extracted.TraceID(), parent.TraceID())
	}
	if extracted.SpanID() == parent.SpanID() {
		t.Error("publish span was not propagated as the message parent")
	}
}

func TestPublishTripCompletedReturnsWriteError(t *testing.T) {
	wantErr := errors.New("broker unavailable")
	writer := &testMessageWriter{err: wantErr}
	producer := &TripCompletedProducer{
		writer:   writer,
		topic:    testTripEventsTopic,
		now:      time.Now,
		duration: testPublishDuration(t),
	}
	finishedAt := time.Now()

	err := producer.PublishTripCompleted(context.Background(), &trip.Trip{
		ID:         testTripID,
		StartedAt:  finishedAt,
		FinishedAt: &finishedAt,
	})
	if !errors.Is(err, wantErr) {
		t.Errorf("PublishTripCompleted() error = %v, want wrapped %v", err, wantErr)
	}
}

func TestPublishTripCompletedRejectsMissingTripData(t *testing.T) {
	producer := &TripCompletedProducer{writer: &testMessageWriter{}, now: time.Now}
	if err := producer.PublishTripCompleted(context.Background(), nil); err == nil {
		t.Error("PublishTripCompleted(nil) error = nil, want validation error")
	}
	if err := producer.PublishTripCompleted(context.Background(), &trip.Trip{}); err == nil {
		t.Error("PublishTripCompleted() without finished_at error = nil, want validation error")
	}
}

func TestNewTripCompletedProducerValidatesConfiguration(t *testing.T) {
	for _, test := range []struct {
		name    string
		brokers string
		topic   string
	}{
		{name: "missing broker", topic: testTripEventsTopic},
		{name: "empty broker entry", brokers: "broker:9092,", topic: testTripEventsTopic},
		{name: "missing topic", brokers: "broker:9092"},
	} {
		t.Run(test.name, func(t *testing.T) {
			if _, err := NewTripCompletedProducer(test.brokers, test.topic); err == nil {
				t.Fatal("NewTripCompletedProducer() error = nil, want configuration error")
			}
		})
	}
}

func TestTripCompletedProducerClose(t *testing.T) {
	writer := &testMessageWriter{}
	producer := &TripCompletedProducer{writer: writer}

	if err := producer.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}
	if !writer.closed {
		t.Error("Close() did not close the writer")
	}
}

func TestDeadLetterProducerCopiesMessageAndAddsHeaders(t *testing.T) {
	occurredAt := time.Date(2026, 12, 6, 12, 30, 0, 0, time.UTC)
	writer := &testMessageWriter{}
	producer := &DeadLetterProducer{
		writer:   writer,
		topic:    "trip.commands.v1.dlq",
		now:      func() time.Time { return occurredAt },
		duration: testPublishDuration(t),
	}
	original := kafka.Message{
		Topic:     testCommandsTopic,
		Partition: 3,
		Offset:    17,
		Key:       []byte("driver-123"),
		Value:     []byte(`{"broken"`),
		Headers:   []kafka.Header{{Key: "content-type", Value: []byte("application/json")}},
	}
	cause := errors.New("invalid command")

	if err := producer.Publish(context.Background(), original, "invalid_command", cause); err != nil {
		t.Fatalf("Publish() error = %v", err)
	}
	if len(writer.messages) != 1 {
		t.Fatalf("message count = %d, want 1", len(writer.messages))
	}
	message := writer.messages[0]
	if message.Topic != "trip.commands.v1.dlq" || string(message.Key) != string(original.Key) ||
		string(message.Value) != string(original.Value) {
		t.Fatalf("DLQ message = %#v, want original key/value on DLQ topic", message)
	}

	headers := make(map[string]string, len(message.Headers))
	for _, header := range message.Headers {
		headers[header.Key] = string(header.Value)
	}
	for key, want := range map[string]string{
		"content-type":           "application/json",
		"dlq.reason":             "invalid_command",
		"dlq.error":              cause.Error(),
		"dlq.original_topic":     original.Topic,
		"dlq.original_partition": "3",
		"dlq.original_offset":    "17",
		"dlq.occurred_at":        occurredAt.Format(time.RFC3339Nano),
	} {
		if headers[key] != want {
			t.Errorf("%s header = %q, want %q", key, headers[key], want)
		}
	}
}
