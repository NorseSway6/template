package tripcommands

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"

	domaintrip "github.com/NorseSway6/template.git/internal/domain/trip"
	"github.com/NorseSway6/template.git/internal/model"
)

const (
	testCommandsTopic = "trip.commands.v1"
	testCreatedTripID = "trip-123"
)

const validCommand = `{
	"command_id":"aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa",
	"user_id":"11111111-1111-4111-8111-111111111111",
	"driver_id":"22222222-2222-4222-8222-222222222222",
	"start_point":{"latitude":59.9,"longitude":30.3},
	"end_point":{"latitude":59.8,"longitude":30.4},
	"price":1450,
	"issued_at":"2026-08-24T12:00:00Z",
	"future_field":"ignored"
}`

type testUsecase struct {
	do func(context.Context, model.CreateTripInput, string) (*domaintrip.Trip, bool, error)
}

func (u testUsecase) DoFromCommand(ctx context.Context, input model.CreateTripInput, commandID string) (*domaintrip.Trip, bool, error) {
	return u.do(ctx, input, commandID)
}

type testMetrics struct {
	mu             sync.Mutex
	results        []string
	lags           []int64
	commitFailures []string
}

func (m *testMetrics) Consumed(_ context.Context, result string) {
	m.mu.Lock()
	m.results = append(m.results, result)
	m.mu.Unlock()
}

func (m *testMetrics) Lag(_ context.Context, lag int64) {
	m.mu.Lock()
	m.lags = append(m.lags, lag)
	m.mu.Unlock()
}

func (m *testMetrics) OffsetCommitFailed(_ context.Context, stage string) {
	m.mu.Lock()
	m.commitFailures = append(m.commitFailures, stage)
	m.mu.Unlock()
}

type testReader struct {
	messages    chan kafka.Message
	commits     chan kafka.Message
	commitCalls chan struct{}
	closed      chan struct{}
	closeOnce   sync.Once
	closeStart  chan struct{}
	closeWait   chan struct{}
	stats       kafka.ReaderStats
	commitErr   error
	commitErrFn func() error
	closeErr    error
}

func newTestReader(messages ...kafka.Message) *testReader {
	ch := make(chan kafka.Message, len(messages))
	for _, message := range messages {
		ch <- message
	}
	return &testReader{
		messages:    ch,
		commits:     make(chan kafka.Message, len(messages)),
		commitCalls: make(chan struct{}, 1024),
		closed:      make(chan struct{}),
	}
}

func (r *testReader) FetchMessage(ctx context.Context) (kafka.Message, error) {
	select {
	case message := <-r.messages:
		return message, nil
	case <-r.closed:
		return kafka.Message{}, io.EOF
	case <-ctx.Done():
		return kafka.Message{}, ctx.Err()
	}
}

func (r *testReader) CommitMessages(ctx context.Context, messages ...kafka.Message) error {
	r.commitCalls <- struct{}{}
	if err := ctx.Err(); err != nil {
		return err
	}
	if r.commitErrFn != nil {
		if err := r.commitErrFn(); err != nil {
			return err
		}
	}
	if r.commitErr != nil {
		return r.commitErr
	}
	for _, message := range messages {
		r.commits <- message
	}
	return nil
}

func (r *testReader) Stats() kafka.ReaderStats {
	return r.stats
}

func (r *testReader) GroupLag(context.Context) (int64, error) {
	return 0, nil
}

func (r *testReader) Close() error {
	r.closeOnce.Do(func() {
		close(r.closed)
		if r.closeStart != nil {
			close(r.closeStart)
			<-r.closeWait
		}
	})
	return r.closeErr
}

type testDLQ struct {
	messages chan kafka.Message
	reasons  chan string
	err      error
}

func newTestDLQ() *testDLQ {
	return &testDLQ{messages: make(chan kafka.Message, 4), reasons: make(chan string, 4)}
}

func (d *testDLQ) Publish(_ context.Context, message kafka.Message, reason string, _ error) error {
	d.messages <- message
	d.reasons <- reason
	return d.err
}

func (*testDLQ) Close() error {
	return nil
}

func newTestConsumer(t *testing.T, r *testReader, dlq *testDLQ, uc createTripUsecase, metrics *testMetrics) *Consumer {
	t.Helper()
	consumer, err := New(r, dlq, uc, metrics, time.Second, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	return consumer
}

func waitForMessage(t *testing.T, ch <-chan kafka.Message) kafka.Message {
	t.Helper()
	select {
	case message := <-ch:
		return message
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for Kafka message")
		return kafka.Message{}
	}
}

func waitForSignal(t *testing.T, ch <-chan struct{}) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for signal")
	}
}

func TestDecodeCommandValidatesAndConverts(t *testing.T) {
	input, commandID, err := decodeCommand([]byte(validCommand))
	if err != nil {
		t.Fatalf("decodeCommand() error = %v", err)
	}
	if commandID != "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa" {
		t.Errorf("command_id = %q", commandID)
	}
	if input.UserID != "11111111-1111-4111-8111-111111111111" ||
		input.DriverID != "22222222-2222-4222-8222-222222222222" ||
		input.Price != 1450 || input.StartPoint.Latitude != 59.9 || input.EndPoint.Longitude != 30.4 {
		t.Errorf("decoded input = %#v", input)
	}
}

func TestDecodeCommandRejectsMalformedAndInvalidData(t *testing.T) {
	for _, value := range []string{
		`{`,
		`{"command_id":"bad"}`,
		`{"command_id":"aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa","user_id":"11111111-1111-4111-8111-111111111111","driver_id":"22222222-2222-4222-8222-222222222222","start_point":{"latitude":100,"longitude":30},"end_point":{"latitude":0,"longitude":0},"price":1,"issued_at":"2026-08-24T12:00:00Z"}`,
		validCommand + ` {}`,
	} {
		if _, _, err := decodeCommand([]byte(value)); err == nil {
			t.Errorf("decodeCommand(%q) error = nil, want validation error", value)
		} else if !isInvalidCommandError(err) {
			t.Errorf("decodeCommand(%q) error type = %T, want trip.ValidationError", value, err)
		}
	}
}

func TestConsumerCommitsOnlyAfterCommandProcessing(t *testing.T) {
	message := kafka.Message{
		Topic:     testCommandsTopic,
		Partition: 1,
		Offset:    12,
		Value:     []byte(validCommand),
	}
	reader := newTestReader(message)
	metrics := &testMetrics{}
	processed := make(chan struct{})
	consumer := newTestConsumer(t, reader, newTestDLQ(), testUsecase{
		do: func(_ context.Context, _ model.CreateTripInput, commandID string) (*domaintrip.Trip, bool, error) {
			if commandID != "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa" {
				t.Errorf("command ID = %q", commandID)
			}
			close(processed)
			return &domaintrip.Trip{ID: testCreatedTripID}, false, nil
		},
	}, metrics)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- consumer.Run(ctx) }()
	<-processed
	committed := waitForMessage(t, reader.commits)
	if committed.Offset != message.Offset {
		t.Errorf("committed offset = %d, want %d", committed.Offset, message.Offset)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if len(metrics.results) != 1 || metrics.results[0] != resultSuccess {
		t.Errorf("consumed results = %v, want [%s]", metrics.results, resultSuccess)
	}
}

func TestConsumerContinuesW3CTraceFromKafkaHeaders(t *testing.T) {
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
		TraceID:    trace.TraceID{16, 15, 14, 13, 12, 11, 10, 9, 8, 7, 6, 5, 4, 3, 2, 1},
		SpanID:     trace.SpanID{8, 7, 6, 5, 4, 3, 2, 1},
		TraceFlags: trace.FlagsSampled,
		Remote:     true,
	})
	carrier := propagation.MapCarrier{}
	otel.GetTextMapPropagator().Inject(trace.ContextWithRemoteSpanContext(context.Background(), parent), carrier)
	headers := make([]kafka.Header, 0, len(carrier))
	for key, value := range carrier {
		headers = append(headers, kafka.Header{Key: key, Value: []byte(value)})
	}

	var usecaseSpan trace.SpanContext
	reader := newTestReader(kafka.Message{
		Topic: testCommandsTopic, Offset: 14, Value: []byte(validCommand), Headers: headers,
	})
	consumer := newTestConsumer(t, reader, newTestDLQ(), testUsecase{
		do: func(ctx context.Context, _ model.CreateTripInput, _ string) (*domaintrip.Trip, bool, error) {
			usecaseSpan = trace.SpanFromContext(ctx).SpanContext()
			return &domaintrip.Trip{ID: testCreatedTripID}, false, nil
		},
	}, &testMetrics{})

	if err := consumer.processMessage(context.Background(), <-reader.messages); err != nil {
		t.Fatalf("processMessage() error = %v", err)
	}
	if !usecaseSpan.IsValid() {
		t.Fatal("usecase received no active consume span")
	}
	if usecaseSpan.TraceID() != parent.TraceID() {
		t.Errorf("consume trace ID = %s, want parent trace ID %s", usecaseSpan.TraceID(), parent.TraceID())
	}
	if usecaseSpan.SpanID() == parent.SpanID() {
		t.Error("consumer did not create a child span")
	}
}

func TestConsumerSendsInvalidCommandToDLQBeforeCommit(t *testing.T) {
	message := kafka.Message{
		Topic:     testCommandsTopic,
		Partition: 2,
		Offset:    42,
		Key:       []byte("driver-123"),
		Value:     []byte(`{"broken"`),
	}
	reader := newTestReader(message)
	dlq := newTestDLQ()
	metrics := &testMetrics{}
	consumer := newTestConsumer(t, reader, dlq, testUsecase{
		do: func(context.Context, model.CreateTripInput, string) (*domaintrip.Trip, bool, error) {
			t.Fatal("usecase called for invalid command")
			return nil, false, nil
		},
	}, metrics)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- consumer.Run(ctx) }()
	got := waitForMessage(t, dlq.messages)
	if got.Offset != message.Offset || string(got.Value) != string(message.Value) {
		t.Errorf("DLQ message = %#v, want original message", got)
	}
	if reason := <-dlq.reasons; reason != "invalid_command" {
		t.Errorf("DLQ reason = %q, want invalid_command", reason)
	}
	if committed := waitForMessage(t, reader.commits); committed.Offset != message.Offset {
		t.Errorf("committed offset = %d, want %d", committed.Offset, message.Offset)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if len(metrics.results) != 1 || metrics.results[0] != resultDLQ {
		t.Errorf("consumed results = %v, want [%s]", metrics.results, resultDLQ)
	}
}

func TestConsumerCommitsToDLQWithFreshContextAfterProcessingTimeout(t *testing.T) {
	message := kafka.Message{
		Topic: testCommandsTopic, Partition: 2, Offset: 43, Value: []byte(validCommand),
	}
	reader := newTestReader(message)
	dlq := newTestDLQ()
	consumer, err := New(reader, dlq, testUsecase{
		do: func(ctx context.Context, _ model.CreateTripInput, _ string) (*domaintrip.Trip, bool, error) {
			<-ctx.Done()
			return nil, false, ctx.Err()
		},
	}, &testMetrics{}, 20*time.Millisecond, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	defer consumer.Close()

	if err := consumer.processMessage(context.Background(), message); err != nil {
		t.Fatalf("processMessage() error = %v", err)
	}
	if got := waitForMessage(t, dlq.messages); got.Offset != message.Offset {
		t.Errorf("DLQ offset = %d, want %d", got.Offset, message.Offset)
	}
	if got := waitForMessage(t, reader.commits); got.Offset != message.Offset {
		t.Errorf("committed offset = %d, want %d", got.Offset, message.Offset)
	}
}

func TestConsumerDistinguishesDLQDeliveryFromOffsetCommitFailure(t *testing.T) {
	message := kafka.Message{Topic: testCommandsTopic, Partition: 2, Offset: 44, Value: []byte(`{`)}
	reader := newTestReader(message)
	var commitAttempts atomic.Int32
	reader.commitErrFn = func() error {
		if commitAttempts.Add(1) <= 2 {
			return errors.New("broker unavailable")
		}
		return nil
	}
	dlq := newTestDLQ()
	metrics := &testMetrics{}
	consumer, err := New(reader, dlq, testUsecase{
		do: func(context.Context, model.CreateTripInput, string) (*domaintrip.Trip, bool, error) {
			return nil, false, nil
		},
	}, metrics, 20*time.Millisecond, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	consumer.commitRetryWait = time.Millisecond
	defer consumer.Close()

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- consumer.Run(ctx) }()
	if got := waitForMessage(t, reader.commits); got.Offset != message.Offset {
		t.Errorf("committed offset = %d, want %d", got.Offset, message.Offset)
	}
	if len(dlq.messages) != 1 {
		t.Fatalf("DLQ messages = %d, want 1", len(dlq.messages))
	}
	select {
	case err := <-done:
		t.Fatalf("Run() stopped after recovering from offset commit errors: %v", err)
	default:
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run() error after cancellation = %v", err)
	}
	if len(metrics.results) != 1 || metrics.results[0] != resultDLQ {
		t.Errorf("consumed results = %v, want [%s]", metrics.results, resultDLQ)
	}
	if len(metrics.commitFailures) != 2 || metrics.commitFailures[0] != "dlq" || metrics.commitFailures[1] != "dlq" {
		t.Errorf("offset commit failures = %v, want [dlq dlq]", metrics.commitFailures)
	}
}

func TestConsumerKeepsRunningWhenDLQOffsetCommitKeepsFailing(t *testing.T) {
	message := kafka.Message{Topic: testCommandsTopic, Partition: 2, Offset: 45, Value: []byte(`{`)}
	reader := newTestReader(message)
	dlq := newTestDLQ()
	brokerAvailable := atomic.Bool{}
	reader.commitErrFn = func() error {
		if !brokerAvailable.Load() {
			return errors.New("broker unavailable")
		}
		return nil
	}
	metrics := &testMetrics{}
	consumer := newTestConsumer(t, reader, dlq, testUsecase{
		do: func(context.Context, model.CreateTripInput, string) (*domaintrip.Trip, bool, error) {
			return nil, false, nil
		},
	}, metrics)
	consumer.commitRetryWait = time.Millisecond

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- consumer.Run(ctx) }()
	waitForMessage(t, dlq.messages)
	waitForSignal(t, reader.commitCalls)

	select {
	case err := <-done:
		t.Fatalf("Run() stopped while Kafka offset commit was unavailable: %v", err)
	case <-time.After(25 * time.Millisecond):
	}
	brokerAvailable.Store(true)
	if got := waitForMessage(t, reader.commits); got.Offset != message.Offset {
		t.Errorf("committed offset = %d, want %d", got.Offset, message.Offset)
	}
	select {
	case err := <-done:
		t.Fatalf("Run() stopped after broker recovered: %v", err)
	default:
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run() error after cancellation = %v", err)
	}
}

func TestConsumerContinuesPartitionAfterSendingInvalidCommandToDLQ(t *testing.T) {
	invalidMessage := kafka.Message{
		Topic:     testCommandsTopic,
		Partition: 1,
		Offset:    20,
		Value:     []byte(`{`),
	}
	validMessage := kafka.Message{
		Topic:     testCommandsTopic,
		Partition: 1,
		Offset:    21,
		Value:     []byte(validCommand),
	}
	reader := newTestReader(invalidMessage, validMessage)
	processed := make(chan struct{}, 1)
	consumer := newTestConsumer(t, reader, newTestDLQ(), testUsecase{
		do: func(context.Context, model.CreateTripInput, string) (*domaintrip.Trip, bool, error) {
			processed <- struct{}{}
			return &domaintrip.Trip{ID: testCreatedTripID}, false, nil
		},
	}, &testMetrics{})

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- consumer.Run(ctx) }()

	if got := waitForMessage(t, reader.commits); got.Offset != invalidMessage.Offset {
		t.Fatalf("first committed offset = %d, want %d", got.Offset, invalidMessage.Offset)
	}
	select {
	case <-processed:
	case <-time.After(time.Second):
		t.Fatal("valid command after DLQ message was not processed")
	}
	if got := waitForMessage(t, reader.commits); got.Offset != validMessage.Offset {
		t.Errorf("second committed offset = %d, want %d", got.Offset, validMessage.Offset)
	}

	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run() error = %v", err)
	}
}

func TestConsumerCommitsDuplicateDeliveryAndRecordsMetric(t *testing.T) {
	message := kafka.Message{
		Topic:     testCommandsTopic,
		Partition: 1,
		Offset:    13,
		Value:     []byte(validCommand),
	}
	reader := newTestReader(message)
	metrics := &testMetrics{}
	consumer := newTestConsumer(t, reader, newTestDLQ(), testUsecase{
		do: func(context.Context, model.CreateTripInput, string) (*domaintrip.Trip, bool, error) {
			return nil, true, nil
		},
	}, metrics)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- consumer.Run(ctx) }()
	if got := waitForMessage(t, reader.commits); got.Offset != message.Offset {
		t.Errorf("committed offset = %d, want %d", got.Offset, message.Offset)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if len(metrics.results) != 1 || metrics.results[0] != resultDuplicate {
		t.Errorf("consumed results = %v, want [%s]", metrics.results, resultDuplicate)
	}
}

func TestConsumerKeepsRunningWhenOffsetCommitFails(t *testing.T) {
	reader := newTestReader(kafka.Message{Topic: testCommandsTopic, Offset: 14, Value: []byte(validCommand)})
	reader.commitErr = errors.New("broker unavailable")
	metrics := &testMetrics{}
	consumer := newTestConsumer(t, reader, newTestDLQ(), testUsecase{
		do: func(context.Context, model.CreateTripInput, string) (*domaintrip.Trip, bool, error) {
			return &domaintrip.Trip{ID: testCreatedTripID}, false, nil
		},
	}, metrics)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- consumer.Run(ctx) }()
	select {
	case <-reader.commitCalls:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for offset commit")
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run() error = %v, want nil after cancellation", err)
	}
	if len(reader.commits) != 0 {
		t.Fatal("offset committed despite commit error")
	}
	if len(metrics.results) != 1 || metrics.results[0] != resultError {
		t.Errorf("consumed results = %v, want [%s]", metrics.results, resultError)
	}
}

func TestConsumerDoesNotCommitWhenDLQPublishFails(t *testing.T) {
	reader := newTestReader(kafka.Message{Topic: testCommandsTopic, Offset: 5, Value: []byte(`{`)})
	dlq := newTestDLQ()
	dlq.err = errors.New("broker unavailable")
	consumer := newTestConsumer(t, reader, dlq, testUsecase{
		do: func(context.Context, model.CreateTripInput, string) (*domaintrip.Trip, bool, error) {
			return nil, false, nil
		},
	}, &testMetrics{})

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- consumer.Run(ctx) }()
	waitForMessage(t, dlq.messages)
	cancel()
	err := <-done
	if err != nil {
		t.Fatalf("Run() error = %v, want nil after cancellation", err)
	}
	if len(reader.commits) != 0 {
		t.Fatal("offset committed even though DLQ publish failed")
	}
}

func TestConsumerProcessesDifferentPartitionsConcurrently(t *testing.T) {
	reader := newTestReader(
		kafka.Message{Topic: testCommandsTopic, Partition: 0, Offset: 1, Value: []byte(validCommand)},
		kafka.Message{Topic: testCommandsTopic, Partition: 1, Offset: 1, Value: []byte(validCommand)},
	)
	entered := make(chan struct{}, 2)
	release := make(chan struct{})
	consumer := newTestConsumer(t, reader, newTestDLQ(), testUsecase{
		do: func(context.Context, model.CreateTripInput, string) (*domaintrip.Trip, bool, error) {
			entered <- struct{}{}
			<-release
			return &domaintrip.Trip{}, false, nil
		},
	}, &testMetrics{})

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- consumer.Run(ctx) }()

	for range 2 {
		select {
		case <-entered:
		case <-time.After(time.Second):
			cancel()
			close(release)
			t.Fatal("consumer did not process both partitions concurrently")
		}
	}
	close(release)
	waitForMessage(t, reader.commits)
	waitForMessage(t, reader.commits)
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run() error = %v", err)
	}
}

func TestConsumerSlowPartitionDoesNotBlockDispatchToOtherPartitions(t *testing.T) {
	messages := []kafka.Message{
		{Topic: testCommandsTopic, Partition: 0, Offset: 1, Value: []byte(validCommand)},
		{Topic: testCommandsTopic, Partition: 0, Offset: 2, Value: []byte(validCommand)},
		{Topic: testCommandsTopic, Partition: 0, Offset: 3, Value: []byte(validCommand)},
		{Topic: testCommandsTopic, Partition: 1, Offset: 1, Value: []byte(validCommand)},
	}
	reader := newTestReader(messages...)
	entered := make(chan struct{}, len(messages))
	release := make(chan struct{})
	consumer := newTestConsumer(t, reader, newTestDLQ(), testUsecase{
		do: func(context.Context, model.CreateTripInput, string) (*domaintrip.Trip, bool, error) {
			entered <- struct{}{}
			<-release
			return &domaintrip.Trip{}, false, nil
		},
	}, &testMetrics{})

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- consumer.Run(ctx) }()

	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("consumer did not start the first partition-0 command")
	}
	select {
	case <-entered:
	case <-time.After(time.Second):
		close(release)
		cancel()
		t.Fatal("partition 1 command was blocked behind queued partition 0 commands")
	}

	close(release)
	for range len(messages) {
		waitForMessage(t, reader.commits)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run() error = %v", err)
	}
}

func TestConsumerAbortCancelsInFlightCommand(t *testing.T) {
	reader := newTestReader(kafka.Message{
		Topic: testCommandsTopic, Partition: 0, Offset: 1, Value: []byte(validCommand),
	})
	reader.closeStart = make(chan struct{})
	reader.closeWait = make(chan struct{})
	defer close(reader.closeWait)
	entered := make(chan struct{})
	consumer := newTestConsumer(t, reader, newTestDLQ(), testUsecase{
		do: func(ctx context.Context, _ model.CreateTripInput, _ string) (*domaintrip.Trip, bool, error) {
			close(entered)
			<-ctx.Done()
			return nil, false, ctx.Err()
		},
	}, &testMetrics{})

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- consumer.Run(ctx) }()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("consumer did not start command processing")
	}

	cancel()
	consumer.Abort()
	select {
	case <-reader.closeStart:
	case <-time.After(time.Second):
		t.Fatal("Abort() did not start closing the reader")
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run() error = %v, want nil on cancellation", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Abort() did not cancel the in-flight command")
	}
	select {
	case <-reader.closed:
	case <-time.After(time.Second):
		t.Fatal("Abort() did not close the reader")
	}
}
