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
	resultSuccess         = "success"
	resultDuplicate       = "duplicate"
	resultError           = "error"
	resultDLQ             = "dlq"
	partitionConcurrency  = 8
	lagPollInterval       = 5 * time.Second
	offsetCommitTimeout   = time.Second
	offsetCommitRetryWait = time.Second
)

// Consumer представляет потребителя команд создания поездок из Kafka.
type Consumer struct {
	reader          reader
	dlq             deadLetterPublisher
	usecase         createTripUsecase
	metrics         metrics
	logger          *slog.Logger
	timeout         time.Duration
	workCtx         context.Context
	cancelWork      context.CancelFunc
	commitRetryWait time.Duration
	readerClose     sync.Once
	readerCloseErr  error
	abortOnce       sync.Once
	closeOnce       sync.Once
	closeErr        error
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

// partitionWorker сохраняет порядок команд одной партиции и не блокирует dispatcher на медленной партиции.
type partitionWorker struct {
	mu       sync.Mutex
	messages []kafka.Message
	wake     chan struct{}
	closed   bool
}

// newPartitionWorker создает новый экземпляр partitionWorker.
func newPartitionWorker() *partitionWorker {
	return &partitionWorker{wake: make(chan struct{}, 1)}
}

// enqueue добавляет сообщение в очередь partitionWorker и уведомляет о его наличии.
func (w *partitionWorker) enqueue(message kafka.Message) {
	w.mu.Lock()
	if !w.closed {
		w.messages = append(w.messages, message)
	}
	w.mu.Unlock()
	select {
	case w.wake <- struct{}{}:
	default:
	}
}

// next возвращает следующее сообщение из очереди partitionWorker, блокируя вызов до появления сообщения или закрытия worker.
func (w *partitionWorker) next(ctx context.Context) (kafka.Message, bool) {
	for {
		if ctx.Err() != nil {
			return kafka.Message{}, false
		}
		w.mu.Lock()
		if len(w.messages) > 0 {
			message := w.messages[0]
			w.messages[0] = kafka.Message{}
			w.messages = w.messages[1:]
			w.mu.Unlock()
			return message, true
		}
		closed := w.closed
		w.mu.Unlock()
		if closed {
			return kafka.Message{}, false
		}

		select {
		case <-ctx.Done():
			return kafka.Message{}, false
		case <-w.wake:
		}
	}
}

// close закрывает partitionWorker и разблокирует next, чтобы завершить обработку сообщений.
func (w *partitionWorker) close() {
	w.mu.Lock()
	w.closed = true
	w.mu.Unlock()
	select {
	case w.wake <- struct{}{}:
	default:
	}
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
	workCtx, cancelWork := context.WithCancel(context.Background())
	return &Consumer{
		reader: r, dlq: dlq, usecase: uc, metrics: commandMetrics, timeout: timeout, logger: logger,
		workCtx: workCtx, cancelWork: cancelWork, commitRetryWait: offsetCommitRetryWait,
	}, nil
}

// Run запускает основной цикл обработки сообщений из Kafka.
func (c *Consumer) Run(ctx context.Context) error {
	fetchCtx, cancelFetch := context.WithCancel(ctx)
	defer cancelFetch()

	workers := make(map[int]*partitionWorker)
	slots := make(chan struct{}, partitionConcurrency)
	workerErrors := make(chan error, partitionConcurrency)
	var workerGroup sync.WaitGroup
	lagCtx, cancelLag := context.WithCancel(fetchCtx)
	var lagGroup sync.WaitGroup
	lagGroup.Add(1)
	go func() {
		defer lagGroup.Done()
		c.reportGroupLag(lagCtx)
	}()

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

		worker, ok := workers[message.Partition]
		if !ok {
			worker = newPartitionWorker()
			workers[message.Partition] = worker
			workerGroup.Add(1)
			go func(partition int, partitionQueue *partitionWorker) {
				defer workerGroup.Done()
				for {
					message, ok := partitionQueue.next(fetchCtx)
					if !ok {
						return
					}
					select {
					case slots <- struct{}{}:
					case <-fetchCtx.Done():
						return
					}
					if fetchCtx.Err() != nil {
						<-slots
						return
					}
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
		worker.enqueue(message)
	}

	cancelLag()
	lagGroup.Wait()
	for _, worker := range workers {
		worker.close()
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
	stopAbort := context.AfterFunc(c.workCtx, cancel)
	defer stopAbort()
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
				c.metrics.OffsetCommitFailed(processCtx, "processed")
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

	c.logger.ErrorContext(processCtx, "trip command sent to DLQ",
		"topic", message.Topic,
		"partition", message.Partition,
		"offset", message.Offset,
		"reason", reason,
		"error", err,
	)
	c.metrics.Consumed(traceCtx, resultDLQ)
	if commitErr := c.commitAfterDLQ(traceCtx, message); commitErr != nil {
		c.logger.WarnContext(processCtx, "commit trip command offset failed after DLQ delivery",
			"topic", message.Topic,
			"partition", message.Partition,
			"offset", message.Offset,
			"error", commitErr,
		)
		return commitErr
	}
	return nil
}

// reportGroupLag периодически вычисляет отставание группы потребителей по сравнению с последними сообщениями в топике и отправляет метрики.
func (c *Consumer) reportGroupLag(ctx context.Context) {
	report := func() {
		lag, err := c.reader.GroupLag(ctx)
		if err != nil {
			if ctx.Err() == nil {
				c.logger.WarnContext(ctx, "read trip commands consumer group lag failed", "error", err)
			}
			return
		}
		c.metrics.Lag(ctx, lag)
	}

	report()
	ticker := time.NewTicker(lagPollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			report()
		}
	}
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

// commitAfterDLQ подтверждает обработку сообщения после отправки в DLQ, повторяя попытки при неудаче.
func (c *Consumer) commitAfterDLQ(ctx context.Context, message kafka.Message) error {
	retryCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	stopAbort := context.AfterFunc(c.workCtx, cancel)
	defer stopAbort()
	defer cancel()

	var lastErr error
	attempt := 0
	for {
		if retryCtx.Err() != nil {
			return errors.Join(lastErr, retryCtx.Err())
		}

		commitCtx, cancelCommit := context.WithTimeout(retryCtx, offsetCommitTimeout)
		lastErr = c.commit(commitCtx, message)
		cancelCommit()
		if lastErr == nil {
			return nil
		}
		attempt++
		c.metrics.OffsetCommitFailed(retryCtx, "dlq")

		if attempt == 1 || attempt%10 == 0 {
			c.logger.WarnContext(retryCtx, "commit trip command offset failed after DLQ delivery; retrying",
				"topic", message.Topic,
				"partition", message.Partition,
				"offset", message.Offset,
				"attempt", attempt,
				"error", lastErr,
			)
		}
		timer := time.NewTimer(c.commitRetryWait)
		select {
		case <-retryCtx.Done():
			timer.Stop()
			return errors.Join(lastErr, retryCtx.Err())
		case <-timer.C:
		}
	}
}

// Close закрывает ресурсы Consumer, включая reader и DLQ publisher, объединяя возможные ошибки.
func (c *Consumer) Close() error {
	c.closeOnce.Do(func() {
		c.cancelWork()
		c.closeErr = errors.Join(c.closeReader(), c.dlq.Close())
	})
	return c.closeErr
}

// Abort прерывает обработку сообщений и асинхронно закрывает reader, чтобы разблокировать FetchMessage.
func (c *Consumer) Abort() {
	c.abortOnce.Do(func() {
		c.cancelWork()
		go func() {
			_ = c.closeReader()
		}()
	})
}

// closeReader закрывает reader Consumer, гарантируя, что вызов будет выполнен только один раз.
func (c *Consumer) closeReader() error {
	c.readerClose.Do(func() {
		c.readerCloseErr = c.reader.Close()
	})
	return c.readerCloseErr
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
