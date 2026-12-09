package tripcommands

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/NorseSway6/template.git/internal/domain/trip"
	kafkainfra "github.com/NorseSway6/template.git/internal/infra/kafka"
	"github.com/NorseSway6/template.git/internal/model"
)

const (
	resultSuccess        = "success"
	resultDuplicate      = "duplicate"
	resultError          = "error"
	partitionConcurrency = 8
)

// Consumer представляет потребителя команд создания поездок из Kafka.
type Consumer struct {
	reader  reader
	dlq     deadLetterPublisher
	usecase createTripUsecase
	metrics metrics
	logger  *slog.Logger
	timeout time.Duration
}

// createTripCommand представляет команду создания поездки, полученную из Kafka.
type createTripCommand struct {
	CommandID  *string       `json:"command_id"`
	UserID     *string       `json:"user_id"`
	DriverID   *string       `json:"driver_id"`
	StartPoint *commandPoint `json:"start_point"`
	EndPoint   *commandPoint `json:"end_point"`
	Price      *int64        `json:"price"`
	IssuedAt   *string       `json:"issued_at"`
}

// commandPoint представляет точку на карте.
type commandPoint struct {
	Latitude  *float64 `json:"latitude"`
	Longitude *float64 `json:"longitude"`
}

// partitionWorker представляет воркер для обработки сообщений из одной партиции Kafka.
type partitionWorker struct {
	messages chan kafka.Message
}

// New создает новый экземпляр Consumer для обработки команд создания поездок из Kafka.
func New(
	r reader,
	dlq deadLetterPublisher,
	uc createTripUsecase,
	commandMetrics metrics,
	timeout time.Duration,
	logger *slog.Logger,
) (*Consumer, error) {
	if r == nil {
		return nil, fmt.Errorf("trip commands reader is nil")
	}
	if dlq == nil {
		return nil, fmt.Errorf("trip commands DLQ publisher is nil")
	}
	if uc == nil {
		return nil, fmt.Errorf("trip commands use case is nil")
	}
	if commandMetrics == nil {
		return nil, fmt.Errorf("trip commands metrics are nil")
	}
	if timeout <= 0 {
		return nil, fmt.Errorf("trip commands processing timeout must be positive")
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &Consumer{
		reader: r, dlq: dlq, usecase: uc, metrics: commandMetrics, timeout: timeout, logger: logger,
	}, nil
}

// Run запускает основной цикл обработки сообщений из Kafka.
func (c *Consumer) Run(ctx context.Context) error {
	fetchCtx, cancelFetch := context.WithCancel(ctx)
	defer cancelFetch()

	workers := make(map[int]*partitionWorker)
	slots := make(chan struct{}, partitionConcurrency)
	workerErrors := make(chan error, 1)
	var workerGroup sync.WaitGroup

	runErr := error(nil)
	for {
		select {
		case err := <-workerErrors:
			runErr = err
			cancelFetch()
		default:
		}

		message, err := c.reader.FetchMessage(fetchCtx)
		if err != nil {
			if fetchCtx.Err() != nil || errors.Is(err, io.EOF) {
				break
			}
			c.logger.WarnContext(ctx, "fetch trip command failed; reader will retry", "error", err)
			continue
		}

		if lag := c.reader.Stats().Lag; lag >= 0 {
			c.metrics.Lag(ctx, lag)
		}

		worker, ok := workers[message.Partition]
		if !ok {
			worker = &partitionWorker{messages: make(chan kafka.Message, 1)}
			workers[message.Partition] = worker
			workerGroup.Add(1)
			go func(partition int, partitionWorker *partitionWorker) {
				defer workerGroup.Done()
				for message := range partitionWorker.messages {
					if fetchCtx.Err() != nil {
						return
					}
					slots <- struct{}{}
					if err := c.processMessage(fetchCtx, message); err != nil {
						<-slots
						select {
						case workerErrors <- fmt.Errorf("process command from partition %d offset %d: %w", partition, message.Offset, err):
						default:
						}
						cancelFetch()
						return
					}
					<-slots
				}
			}(message.Partition, worker)
		}

		select {
		case worker.messages <- message:
		case <-fetchCtx.Done():
			runErr = fetchCtx.Err()
		}
		if fetchCtx.Err() != nil {
			break
		}
	}

	for _, worker := range workers {
		close(worker.messages)
	}
	workerGroup.Wait()
	select {
	case err := <-workerErrors:
		runErr = err
	default:
	}
	if errors.Is(runErr, context.Canceled) && ctx.Err() != nil {
		return nil
	}
	return runErr
}

// processMessage обрабатывает одно сообщение из Kafka, выполняя команду создания поездки и обрабатывая возможные ошибки.
func (c *Consumer) processMessage(ctx context.Context, message kafka.Message) error {
	parentCtx := kafkainfra.ExtractTraceContext(ctx, message.Headers)
	traceCtx, span := otel.Tracer("tripgo/kafka").Start(parentCtx, "consume", trace.WithSpanKind(trace.SpanKindConsumer))
	defer span.End()
	span.SetAttributes(
		attribute.String("messaging.system", "kafka"),
		attribute.String("messaging.destination.name", message.Topic),
		attribute.String("messaging.operation.type", "process"),
		attribute.Int("messaging.kafka.partition", message.Partition),
		attribute.Int64("messaging.kafka.offset", message.Offset),
	)
	processCtx, cancel := context.WithTimeout(context.WithoutCancel(traceCtx), c.timeout)
	defer cancel()
	input, commandID, err := decodeCommand(message.Value)
	if err == nil {
		_, duplicate, processErr := c.usecase.DoFromCommand(processCtx, input, commandID)
		if processErr == nil {
			result := resultSuccess
			if duplicate {
				result = resultDuplicate
			}
			if err := c.commit(processCtx, message); err != nil {
				c.metrics.Consumed(processCtx, resultError)
				c.logger.WarnContext(processCtx, "commit trip command offset failed; message may be redelivered",
					"topic", message.Topic,
					"partition", message.Partition,
					"offset", message.Offset,
					"error", err,
				)
				return nil
			}
			c.metrics.Consumed(processCtx, result)
			return nil
		}
		err = processErr
	}
	span.RecordError(err)
	span.SetStatus(otelcodes.Error, err.Error())

	reason := "processing_error"
	if inputErr := isInvalidCommandError(err); inputErr {
		reason = "invalid_command"
	}
	if dlqErr := c.publishToDLQ(traceCtx, message, reason, err); dlqErr != nil {
		span.RecordError(dlqErr)
		c.metrics.Consumed(processCtx, resultError)
		return errors.Join(err, dlqErr)
	}

	c.metrics.Consumed(processCtx, resultError)
	c.logger.ErrorContext(processCtx, "trip command sent to DLQ",
		"topic", message.Topic,
		"partition", message.Partition,
		"offset", message.Offset,
		"reason", reason,
		"error", err,
	)
	if commitErr := c.commit(processCtx, message); commitErr != nil {
		c.logger.WarnContext(processCtx, "commit trip command offset failed after DLQ delivery",
			"topic", message.Topic,
			"partition", message.Partition,
			"offset", message.Offset,
			"error", commitErr,
		)
	}
	return nil
}

// publishToDLQ публикует сообщение в DLQ с указанной причиной и ошибкой, повторяя попытки при неудаче.
func (c *Consumer) publishToDLQ(ctx context.Context, message kafka.Message, reason string, cause error) error {
	var lastErr error
	for attempt := 0; ; attempt++ {
		lastErr = c.dlq.Publish(ctx, message, reason, cause)
		if lastErr == nil {
			return nil
		}
		if attempt == 0 {
			c.logger.ErrorContext(ctx, "send trip command to DLQ failed; retrying",
				"topic", message.Topic,
				"partition", message.Partition,
				"offset", message.Offset,
				"error", lastErr,
				"command_error", cause,
			)
		}

		timer := time.NewTimer(time.Second)
		select {
		case <-ctx.Done():
			timer.Stop()
			return errors.Join(lastErr, ctx.Err())
		case <-timer.C:
		}
	}
}

// commit подтверждает обработку сообщения в Kafka, фиксируя смещение.
func (c *Consumer) commit(ctx context.Context, message kafka.Message) error {
	if err := c.reader.CommitMessages(ctx, message); err != nil {
		return fmt.Errorf("commit trip command offset: %w", err)
	}
	return nil
}

// Close закрывает ресурсы Consumer, включая reader и DLQ publisher, объединяя возможные ошибки.
func (c *Consumer) Close() error {
	return errors.Join(c.reader.Close(), c.dlq.Close())
}

// decodeCommand декодирует JSON-команду создания поездки из байтового массива.
func decodeCommand(value []byte) (model.CreateTripInput, string, error) {
	var command createTripCommand
	decoder := json.NewDecoder(bytes.NewReader(value))
	if err := decoder.Decode(&command); err != nil {
		return model.CreateTripInput{}, "", newCommandValidationError("body", "invalid JSON", err)
	}
	var trailing any
	if err := decoder.Decode(&trailing); !errors.Is(err, io.EOF) {
		if err == nil {
			return model.CreateTripInput{}, "", newCommandValidationError("body", "multiple JSON values", nil)
		}
		return model.CreateTripInput{}, "", newCommandValidationError("body", "invalid trailing JSON", err)
	}
	if command.CommandID == nil || command.UserID == nil || command.DriverID == nil ||
		command.StartPoint == nil || command.EndPoint == nil || command.Price == nil || command.IssuedAt == nil ||
		command.StartPoint.Latitude == nil || command.StartPoint.Longitude == nil ||
		command.EndPoint.Latitude == nil || command.EndPoint.Longitude == nil {
		return model.CreateTripInput{}, "", newCommandValidationError("command", "missing required fields", nil)
	}

	commandID, err := parseUUID("command_id", *command.CommandID)
	if err != nil {
		return model.CreateTripInput{}, "", err
	}
	userID, err := parseUUID("user_id", *command.UserID)
	if err != nil {
		return model.CreateTripInput{}, "", err
	}
	driverID, err := parseUUID("driver_id", *command.DriverID)
	if err != nil {
		return model.CreateTripInput{}, "", err
	}
	if _, err := time.Parse(time.RFC3339, *command.IssuedAt); err != nil {
		return model.CreateTripInput{}, "", newCommandValidationError("issued_at", "must be RFC3339", err)
	}

	input := model.CreateTripInput{
		UserID:   userID,
		DriverID: driverID,
		StartPoint: trip.Point{
			Latitude:  *command.StartPoint.Latitude,
			Longitude: *command.StartPoint.Longitude,
		},
		EndPoint: trip.Point{
			Latitude:  *command.EndPoint.Latitude,
			Longitude: *command.EndPoint.Longitude,
		},
		Price: *command.Price,
	}
	if _, err := trip.New(uuid.NewString(), input.UserID, input.DriverID, input.Price, input.StartPoint, input.EndPoint, time.Now()); err != nil {
		return model.CreateTripInput{}, "", fmt.Errorf("command validation failed: %w", err)
	}
	return input, commandID, nil
}

// parseUUID парсит строку в UUID и проверяет, что она не является нулевым UUID.
func parseUUID(field, value string) (string, error) {
	parsed, err := uuid.Parse(value)
	if err != nil || parsed == uuid.Nil {
		return "", newCommandValidationError(field, "must be a non-zero UUID", err)
	}
	return parsed.String(), nil
}

// newCommandValidationError создает ошибку валидации команды с указанным полем, причиной и исходной ошибкой.
func newCommandValidationError(field, reason string, cause error) error {
	validationErr := &trip.ValidationError{Field: field, Reason: reason}
	if cause == nil {
		return validationErr
	}
	return fmt.Errorf("%w: %w", validationErr, cause)
}

// isInvalidCommandError проверяет, является ли ошибка ошибкой валидации команды.
func isInvalidCommandError(err error) bool {
	var validationErr *trip.ValidationError
	return errors.As(err, &validationErr)
}
