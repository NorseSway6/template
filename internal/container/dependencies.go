package container

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"

	"github.com/NorseSway6/template.git/internal/config"
	tripcommands "github.com/NorseSway6/template.git/internal/consumer/tripcommands"
	"github.com/NorseSway6/template.git/internal/domain/trip"
	pushgateway "github.com/NorseSway6/template.git/internal/gateway/push"
	grpcserver "github.com/NorseSway6/template.git/internal/grpc"
	grpcpositioncreatehandler "github.com/NorseSway6/template.git/internal/grpc/positions/create"
	grpcpositiongethandler "github.com/NorseSway6/template.git/internal/grpc/positions/get"
	grpcwatchpositions "github.com/NorseSway6/template.git/internal/grpc/positions/watch"
	grpccreatehandler "github.com/NorseSway6/template.git/internal/grpc/trip/create"
	grpcfinishhandler "github.com/NorseSway6/template.git/internal/grpc/trip/finish"
	grpcgethandler "github.com/NorseSway6/template.git/internal/grpc/trip/get"
	httpserver "github.com/NorseSway6/template.git/internal/http"
	httpidem "github.com/NorseSway6/template.git/internal/http/idempotency"
	"github.com/NorseSway6/template.git/internal/http/middleware"
	positioncreatehandler "github.com/NorseSway6/template.git/internal/http/positions/create"
	positiongethandler "github.com/NorseSway6/template.git/internal/http/positions/get"
	createhandler "github.com/NorseSway6/template.git/internal/http/trip/create"
	finishhandler "github.com/NorseSway6/template.git/internal/http/trip/finish"
	gethandler "github.com/NorseSway6/template.git/internal/http/trip/get"
	kafkainfra "github.com/NorseSway6/template.git/internal/infra/kafka"
	"github.com/NorseSway6/template.git/internal/infra/postgres"
	"github.com/NorseSway6/template.git/internal/infra/postgres/transaction"
	"github.com/NorseSway6/template.git/internal/infra/telemetry"
	"github.com/NorseSway6/template.git/internal/positionstream"
	idemrepo "github.com/NorseSway6/template.git/internal/repository/idempotency"
	triprepo "github.com/NorseSway6/template.git/internal/repository/trip"
	positioncreateuc "github.com/NorseSway6/template.git/internal/usecase/positions/create"
	positiongetuc "github.com/NorseSway6/template.git/internal/usecase/positions/get"
	createuc "github.com/NorseSway6/template.git/internal/usecase/trip/create"
	finishuc "github.com/NorseSway6/template.git/internal/usecase/trip/finish"
	getuc "github.com/NorseSway6/template.git/internal/usecase/trip/get"
	"github.com/NorseSway6/template.git/internal/worker/positions"
)

// dependencies собирает зависимости сервиса.
type dependencies struct {
	pool            *pgxpool.Pool
	httpMetrics     *middleware.Metrics
	tripMetrics     *telemetry.TripMetrics
	commandMetrics  *telemetry.CommandMetrics
	positionMetrics *telemetry.PositionMetrics
	tripRepo        *triprepo.Repository
	idemRepo        *idemrepo.Repository
	tx              *transaction.TxManager
	positionQueue   *positions.Queue
	positionScanner *positions.Scanner
	positionPool    *positions.Pool
	pushClient      *pushgateway.Client
	tripEvents      *kafkainfra.TripCompletedProducer
	tripCommands    *tripcommands.Consumer
	positionStreams *positionstream.Hub
}

// usecases собирает usecase сервиса.
type usecases struct {
	createTrip     *createuc.Usecase
	getTrip        *getuc.Usecase
	finishTrip     *finishuc.Usecase
	createPosition *positioncreateuc.Usecase
	getPositions   *positiongetuc.Usecase
}

// positionSideEffects реализует побочные эффекты при обработке позиций.
type positionSideEffects struct {
	queue   *positions.Queue
	streams *positionstream.Hub
}

func (e positionSideEffects) Cancel(tripID string) {
	e.queue.Cancel(tripID)
}

func (e positionSideEffects) Publish(position *trip.Position) {
	e.streams.Publish(position)
}

// newDependencies создает зависимости сервиса.
func newDependencies(ctx context.Context, cfg config.Config, logger *slog.Logger) (*dependencies, error) {
	deps := &dependencies{}

	if err := deps.initDatabase(ctx, cfg); err != nil {
		return nil, errors.Join(err, deps.close())
	}
	if err := deps.initTelemetry(); err != nil {
		return nil, errors.Join(err, deps.close())
	}
	deps.initRepositories(cfg)
	if err := deps.initPositionWorkers(cfg, logger); err != nil {
		return nil, errors.Join(err, deps.close())
	}
	if err := deps.initKafka(cfg); err != nil {
		return nil, errors.Join(err, deps.close())
	}
	deps.positionStreams = positionstream.New()
	return deps, nil
}

// initDatabase инициализирует подключение к базе данных.
func (d *dependencies) initDatabase(ctx context.Context, cfg config.Config) error {
	pool, err := postgres.NewPool(ctx, cfg)
	if err != nil {
		return fmt.Errorf("create db pool: %w", err)
	}
	d.pool = pool
	d.tx = transaction.New(pool, cfg.DatabaseQueryTimeout)
	return nil
}

// initTelemetry инициализирует метрики сервиса.
func (d *dependencies) initTelemetry() error {
	var err error
	if d.httpMetrics, err = middleware.NewMetrics(); err != nil {
		return fmt.Errorf("create HTTP metrics: %w", err)
	}
	if d.tripMetrics, err = telemetry.NewTripMetrics(); err != nil {
		return fmt.Errorf("create trip metrics: %w", err)
	}
	if d.positionMetrics, err = telemetry.NewPositionMetrics(); err != nil {
		return fmt.Errorf("create position metrics: %w", err)
	}
	return nil
}

// initRepositories инициализирует репозитории сервиса.
func (d *dependencies) initRepositories(cfg config.Config) {
	d.tripRepo = triprepo.New(d.pool, cfg.DatabaseQueryTimeout)
	d.idemRepo = idemrepo.New(d.pool, cfg.DatabaseQueryTimeout, cfg.DatabaseIdempotencyTTL)
}

// initPositionWorkers инициализирует воркеры для обработки позиций.
func (d *dependencies) initPositionWorkers(cfg config.Config, logger *slog.Logger) error {
	queue, err := positions.NewQueue(int(cfg.PositionQueueSize), d.positionMetrics)
	if err != nil {
		return fmt.Errorf("create position queue: %w", err)
	}
	d.positionQueue = queue

	d.pushClient, err = pushgateway.New(cfg.PushGRPCAddr, cfg.PushRequestTimeout)
	if err != nil {
		return fmt.Errorf("create push service client: %w", err)
	}
	d.positionPool, err = positions.NewPool(
		d.positionQueue, d.pushClient, int(cfg.PositionWorkers),
		cfg.PushRequestTimeout, d.positionMetrics, logger, nil,
	)
	if err != nil {
		return fmt.Errorf("create position worker pool: %w", err)
	}

	ticker, err := positions.NewTicker(cfg.PositionCheckInterval)
	if err != nil {
		return fmt.Errorf("create position scanner ticker: %w", err)
	}
	d.positionScanner, err = positions.NewScanner(
		d.tripRepo, d.positionQueue, ticker, cfg.PositionStaleAfter,
		int(cfg.PositionScanBatchSize), d.positionMetrics, logger, nil,
	)
	if err != nil {
		ticker.Stop()
		return fmt.Errorf("create position scanner: %w", err)
	}
	return nil
}

// initKafka инициализирует producer и consumer Kafka.
func (d *dependencies) initKafka(cfg config.Config) error {
	var err error
	d.tripEvents, err = kafkainfra.NewTripCompletedProducer(cfg.BrokerBrokers, cfg.TripEventsTopic)
	if err != nil {
		return fmt.Errorf("create trip events producer: %w", err)
	}
	d.commandMetrics, err = telemetry.NewCommandMetrics()
	if err != nil {
		return fmt.Errorf("create command metrics: %w", err)
	}
	return nil
}

// newContainer создает контейнер с зависимостями сервиса.
func newContainer(
	ctx context.Context,
	cfg config.Config,
	logger *slog.Logger,
	shutdownOTel func(context.Context) error,
	deps *dependencies,
) (*Container, error) {
	now := func() time.Time { return time.Now().UTC() }
	usecases := newUsecases(deps, now, logger)

	var err error
	deps.tripCommands, err = newCommandConsumer(cfg, logger, deps.commandMetrics, usecases.createTrip)
	if err != nil {
		return nil, err
	}

	grpcSrv, err := newGRPCServer(deps, logger, usecases)
	if err != nil {
		return nil, err
	}
	httpSrv := newHTTPServer(cfg, logger, deps, usecases)
	return &Container{
		cfg:             cfg,
		baseCtx:         context.WithoutCancel(ctx),
		pool:            deps.pool,
		positionQueue:   deps.positionQueue,
		positionScanner: deps.positionScanner,
		positionPool:    deps.positionPool,
		pushClient:      deps.pushClient,
		tripEvents:      deps.tripEvents,
		tripCommands:    deps.tripCommands,
		positionStreams: deps.positionStreams,
		grpcServer:      grpcSrv,
		positionMetrics: deps.positionMetrics,
		server:          httpSrv,
		shutdownOTel:    shutdownOTel,
	}, nil
}

// newUsecases создает usecase сервиса.
func newUsecases(deps *dependencies, now func() time.Time, logger *slog.Logger) usecases {
	createTrip := createuc.New(deps.tripRepo, deps.tx, now, uuid.NewString, deps.tripMetrics, logger)
	getTrip := getuc.New(deps.tripRepo)
	return usecases{
		createTrip: createTrip,
		getTrip:    getTrip,
		finishTrip: finishuc.New(deps.tripRepo, deps.tx, now, deps.tripMetrics, deps.tripEvents, logger, deps.positionStreams),
		createPosition: positioncreateuc.New(
			deps.tripRepo, deps.tx, now, deps.positionMetrics,
			positionSideEffects{queue: deps.positionQueue, streams: deps.positionStreams},
		),
		getPositions: positiongetuc.New(deps.tripRepo),
	}
}

// newCommandConsumer создает consumer для обработки команд.
func newCommandConsumer(
	cfg config.Config,
	logger *slog.Logger,
	commandMetrics *telemetry.CommandMetrics,
	createTrip *createuc.Usecase,
) (*tripcommands.Consumer, error) {
	reader, err := kafkainfra.NewCommandReader(cfg.BrokerBrokers, cfg.TripCommandsTopic, cfg.ConsumerGroup)
	if err != nil {
		return nil, fmt.Errorf("create trip commands reader: %w", err)
	}
	dlqProducer, err := kafkainfra.NewDeadLetterProducer(cfg.BrokerBrokers, cfg.TripCommandsDLQTopic)
	if err != nil {
		return nil, errors.Join(
			fmt.Errorf("create trip commands DLQ producer: %w", err),
			reader.Close(),
		)
	}
	consumer, err := tripcommands.New(
		reader, dlqProducer, createTrip, commandMetrics, cfg.ShutdownTimeout, logger,
	)
	if err != nil {
		return nil, errors.Join(
			fmt.Errorf("create trip commands consumer: %w", err),
			reader.Close(),
			dlqProducer.Close(),
		)
	}
	return consumer, nil
}

// newGRPCServer создает gRPC сервер.
func newGRPCServer(deps *dependencies, logger *slog.Logger, uc usecases) (*grpc.Server, error) {
	service := grpcserver.NewTripService(
		grpccreatehandler.New(uc.createTrip),
		grpcgethandler.New(uc.getTrip),
		grpcfinishhandler.New(uc.finishTrip),
		grpcpositioncreatehandler.New(uc.createPosition),
		grpcpositiongethandler.New(uc.getPositions),
		grpcwatchpositions.New(uc.getTrip, deps.positionStreams),
	)
	server, err := grpcserver.NewServer(service, logger)
	if err != nil {
		return nil, fmt.Errorf("create gRPC server: %w", err)
	}
	return server, nil
}

// newHTTPServer создает HTTP сервер.
func newHTTPServer(cfg config.Config, logger *slog.Logger, deps *dependencies, uc usecases) *http.Server {
	service := httpserver.NewServer(
		createhandler.New(uc.createTrip),
		positioncreatehandler.New(uc.createPosition),
		gethandler.New(uc.getTrip),
		positiongethandler.New(uc.getPositions),
		finishhandler.New(uc.finishTrip),
		httpidem.New(deps.idemRepo, deps.tx),
		deps.pool,
		logger,
		deps.httpMetrics,
		cfg.DatabaseQueryTimeout,
	)
	return &http.Server{
		Addr:              cfg.HttpAddr,
		Handler:           service.Handler(),
		ReadHeaderTimeout: cfg.HTTPReadHeaderTimeout,
		ReadTimeout:       cfg.HTTPReadTimeout,
		WriteTimeout:      cfg.HTTPWriteTimeout,
		IdleTimeout:       cfg.HTTPIdleTimeout,
	}
}

// close освобождает ресурсы зависимостей.
func (d *dependencies) close() error {
	if d.positionStreams != nil {
		d.positionStreams.Close()
	}
	if d.positionScanner != nil {
		d.positionScanner.Stop()
	}
	if d.positionQueue != nil {
		d.positionQueue.Close()
	}

	var pushErr, eventsErr, commandsErr, metricsErr error
	if d.pushClient != nil {
		pushErr = d.pushClient.Close()
	}
	if d.tripEvents != nil {
		eventsErr = d.tripEvents.Close()
	}
	if d.tripCommands != nil {
		commandsErr = d.tripCommands.Close()
	}
	if d.positionMetrics != nil {
		metricsErr = d.positionMetrics.Shutdown()
	}
	if d.pool != nil {
		d.pool.Close()
	}
	return errors.Join(pushErr, eventsErr, commandsErr, metricsErr)
}
