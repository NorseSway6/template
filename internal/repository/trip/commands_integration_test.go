//go:build integration

package trip

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/segmentio/kafka-go"

	tripcommands "github.com/NorseSway6/template.git/internal/consumer/tripcommands"
	domaintrip "github.com/NorseSway6/template.git/internal/domain/trip"
	kafkainfra "github.com/NorseSway6/template.git/internal/infra/kafka"
	"github.com/NorseSway6/template.git/internal/infra/postgres/transaction"
	createuc "github.com/NorseSway6/template.git/internal/usecase/trip/create"
)

type commandIntegrationMetrics struct{}

func (commandIntegrationMetrics) TripCreated(context.Context) {}

func (commandIntegrationMetrics) Consumed(context.Context, string)           {}
func (commandIntegrationMetrics) Lag(context.Context, int64)                 {}
func (commandIntegrationMetrics) OffsetCommitFailed(context.Context, string) {}

func TestCommandConsumedFromKafkaCreatesTripInDatabase(t *testing.T) {
	brokers := os.Getenv("BROKER_BROKERS")
	topic := os.Getenv("TRIP_COMMANDS_TOPIC")
	dlqTopic := os.Getenv("TRIP_COMMANDS_DLQ_TOPIC")
	if brokers == "" || topic == "" || dlqTopic == "" {
		t.Skip("BROKER_BROKERS, TRIP_COMMANDS_TOPIC, and TRIP_COMMANDS_DLQ_TOPIC are required")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	pool := setupIntegrationDB(t, ctx)

	reader, err := kafkainfra.NewCommandReaderWithStartOffset(
		brokers, topic, "trip-command-integration-"+uuid.NewString(), kafka.LastOffset,
	)
	if err != nil {
		t.Fatalf("create command reader: %v", err)
	}
	addresses := strings.Split(brokers, ",")
	for i := range addresses {
		addresses[i] = strings.TrimSpace(addresses[i])
	}
	dlq, err := kafkainfra.NewDeadLetterProducer(brokers, dlqTopic)
	if err != nil {
		_ = reader.Close()
		t.Fatalf("create DLQ producer: %v", err)
	}

	tripRepo := New(pool, 3*time.Second)
	usecase := createuc.New(
		tripRepo,
		transaction.New(pool, 3*time.Second),
		time.Now,
		uuid.NewString,
		commandIntegrationMetrics{},
		slog.New(slog.NewTextHandler(io.Discard, nil)),
	)
	consumer, err := tripcommands.New(
		reader,
		dlq,
		usecase,
		commandIntegrationMetrics{},
		5*time.Second,
		slog.New(slog.NewTextHandler(io.Discard, nil)),
	)
	if err != nil {
		_ = reader.Close()
		_ = dlq.Close()
		t.Fatalf("create command consumer: %v", err)
	}

	runCtx, stopConsumer := context.WithCancel(ctx)
	consumerDone := make(chan error, 1)
	go func() { consumerDone <- consumer.Run(runCtx) }()
	t.Cleanup(func() {
		stopConsumer()
		select {
		case err := <-consumerDone:
			if err != nil {
				t.Errorf("consumer Run() error = %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Error("consumer did not stop after cancellation")
		}
		if err := consumer.Close(); err != nil {
			t.Errorf("close command consumer: %v", err)
		}
	})

	readyDeadline := time.NewTimer(15 * time.Second)
	readyPoll := time.NewTicker(100 * time.Millisecond)
	defer readyDeadline.Stop()
	defer readyPoll.Stop()
	for reader.Stats().Rebalances == 0 {
		select {
		case <-ctx.Done():
			t.Fatalf("consumer did not join Kafka group: %v", ctx.Err())
		case <-readyDeadline.C:
			t.Fatal("consumer did not join Kafka group")
		case <-readyPoll.C:
		}
	}

	commandID := uuid.NewString()
	userID := uuid.NewString()
	driverID := uuid.NewString()
	issuedAt := time.Now().UTC().Format(time.RFC3339Nano)
	value, err := json.Marshal(map[string]any{
		"command_id": commandID,
		"user_id":    userID,
		"driver_id":  driverID,
		"start_point": map[string]float64{
			"latitude": 59.9, "longitude": 30.3,
		},
		"end_point": map[string]float64{
			"latitude": 59.8, "longitude": 30.4,
		},
		"price":     1450,
		"issued_at": issuedAt,
	})
	if err != nil {
		t.Fatalf("marshal command: %v", err)
	}

	writer := &kafka.Writer{
		Addr:         kafka.TCP(addresses...),
		Topic:        topic,
		Balancer:     &kafka.Hash{},
		RequiredAcks: kafka.RequireAll,
	}
	defer func() {
		if err := writer.Close(); err != nil {
			t.Errorf("close command writer: %v", err)
		}
	}()
	if err := writer.WriteMessages(ctx, kafka.Message{Key: []byte(driverID), Value: value}); err != nil {
		t.Fatalf("publish command: %v", err)
	}

	var (
		tripID      string
		gotUserID   string
		gotDriverID string
		gotPrice    int64
		gotStatus   string
	)
	poll := time.NewTicker(100 * time.Millisecond)
	defer poll.Stop()
	for {
		err := pool.QueryRow(ctx, `
			SELECT t.id::text, t.user_id::text, t.driver_id::text, t.price, t.status
			FROM processed_commands pc
			JOIN trips t ON t.id = pc.trip_id
			WHERE pc.command_id = $1
		`, commandID).Scan(&tripID, &gotUserID, &gotDriverID, &gotPrice, &gotStatus)
		if err == nil {
			break
		}
		if err != pgx.ErrNoRows {
			t.Fatalf("query created trip: %v", err)
		}
		select {
		case <-ctx.Done():
			t.Fatalf("trip was not created before timeout: %v", ctx.Err())
		case <-poll.C:
		}
	}

	if _, err := uuid.Parse(tripID); err != nil {
		t.Errorf("created trip ID = %q, want UUID: %v", tripID, err)
	}
	if gotUserID != userID || gotDriverID != driverID || gotPrice != 1450 || gotStatus != domaintrip.StatusActive {
		t.Errorf("created trip = user %q, driver %q, price %d, status %q",
			gotUserID, gotDriverID, gotPrice, gotStatus)
	}
}
