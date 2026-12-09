package container

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"

	"github.com/NorseSway6/template.git/internal/config"
	tripcommands "github.com/NorseSway6/template.git/internal/consumer/tripcommands"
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

// Container собирает зависимости сервиса и управляет его жизненным циклом.
type Container struct {
	cfg             config.Config
	baseCtx         context.Context
	shutdownCtx     context.Context
	cancelShutdown  context.CancelFunc
	pool            *pgxpool.Pool
	server          *http.Server
	grpcServer      *grpc.Server
	positionQueue   *positions.Queue
	positionScanner *positions.Scanner
	positionPool    *positions.Pool
	pushClient      *pushgateway.Client
	tripEvents      *kafkainfra.TripCompletedProducer
	tripCommands    *tripcommands.Consumer
	positionStreams *positionstream.Hub
	positionMetrics *telemetry.PositionMetrics
	shutdownOTel    func(context.Context) error
}

func New(ctx context.Context, cfg config.Config, logger *slog.Logger, shutdownOTel func(context.Context) error) (*Container, error) {
	if logger == nil {
		logger = slog.Default()
	}

	// инфраструктура
	pool, err := postgres.NewPool(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("create db pool: %w", err)
	}
	tx := transaction.New(pool, cfg.DatabaseQueryTimeout)

	// телеметрия
	httpMetrics, err := middleware.NewMetrics()
	if err != nil {
		pool.Close()
		return nil, fmt.Errorf("create HTTP metrics: %w", err)
	}
	tripMetrics, err := telemetry.NewTripMetrics()
	if err != nil {
		pool.Close()
		return nil, fmt.Errorf("create trip metrics: %w", err)
	}
	positionMetrics, err := telemetry.NewPositionMetrics()
	if err != nil {
		pool.Close()
		return nil, fmt.Errorf("create position metrics: %w", err)
	}

	// репозитории
	tripRepo := triprepo.New(pool, cfg.DatabaseQueryTimeout)
	idemRepo := idemrepo.New(pool, cfg.DatabaseQueryTimeout, cfg.DatabaseIdempotencyTTL)

	positionQueue, err := positions.NewQueue(int(cfg.PositionQueueSize), positionMetrics)
	if err != nil {
		pool.Close()
		_ = positionMetrics.Shutdown()
		return nil, fmt.Errorf("create position queue: %w", err)
	}
	pushClient, err := pushgateway.New(cfg.PushGRPCAddr, cfg.PushRequestTimeout)
	if err != nil {
		positionQueue.Close()
		pool.Close()
		_ = positionMetrics.Shutdown()
		return nil, fmt.Errorf("create push service client: %w", err)
	}
	positionPool, err := positions.NewPool(
		positionQueue, pushClient, int(cfg.PositionWorkers),
		cfg.PushRequestTimeout, positionMetrics, logger, nil,
	)
	if err != nil {
		pushCloseErr := pushClient.Close()
		positionQueue.Close()
		pool.Close()
		_ = positionMetrics.Shutdown()
		return nil, errors.Join(fmt.Errorf("create position worker pool: %w", err), pushCloseErr)
	}
	ticker, err := positions.NewTicker(cfg.PositionCheckInterval)
	if err != nil {
		pushCloseErr := pushClient.Close()
		positionQueue.Close()
		pool.Close()
		_ = positionMetrics.Shutdown()
		return nil, errors.Join(fmt.Errorf("create position scanner ticker: %w", err), pushCloseErr)
	}
	positionScanner, err := positions.NewScanner(
		tripRepo, positionQueue, ticker, cfg.PositionStaleAfter,
		int(cfg.PositionScanBatchSize), positionMetrics, logger, nil,
	)
	if err != nil {
		ticker.Stop()
		pushCloseErr := pushClient.Close()
		positionQueue.Close()
		pool.Close()
		_ = positionMetrics.Shutdown()
		return nil, errors.Join(fmt.Errorf("create position scanner: %w", err), pushCloseErr)
	}

	tripEvents, err := kafkainfra.NewTripCompletedProducer(cfg.BrokerBrokers, cfg.TripEventsTopic)
	if err != nil {
		positionScanner.Stop()
		ticker.Stop()
		pushCloseErr := pushClient.Close()
		positionQueue.Close()
		pool.Close()
		_ = positionMetrics.Shutdown()
		return nil, errors.Join(fmt.Errorf("create trip events producer: %w", err), pushCloseErr)
	}
	commandMetrics, err := telemetry.NewCommandMetrics()
	if err != nil {
		positionScanner.Stop()
		ticker.Stop()
		pushCloseErr := pushClient.Close()
		eventsCloseErr := tripEvents.Close()
		positionQueue.Close()
		pool.Close()
		_ = positionMetrics.Shutdown()
		return nil, errors.Join(fmt.Errorf("create command metrics: %w", err), pushCloseErr, eventsCloseErr)
	}

	now := func() time.Time { return time.Now().UTC() }
	positionStreams := positionstream.New()

	// usecase
	createUC := createuc.New(tripRepo, tx, now, uuid.NewString, tripMetrics, logger)
	getUC := getuc.New(tripRepo)
	finishUC := finishuc.New(tripRepo, tx, now, tripMetrics, tripEvents, logger, positionStreams)
	createPositionUC := positioncreateuc.New(tripRepo, tx, now, positionMetrics, positionStreams)
	getPositionsUC := positiongetuc.New(tripRepo)
	commandReader, err := kafkainfra.NewCommandReader(cfg.BrokerBrokers, cfg.TripCommandsTopic, cfg.ConsumerGroup)
	if err != nil {
		positionScanner.Stop()
		ticker.Stop()
		pushCloseErr := pushClient.Close()
		eventsCloseErr := tripEvents.Close()
		positionQueue.Close()
		pool.Close()
		_ = positionMetrics.Shutdown()
		return nil, errors.Join(fmt.Errorf("create trip commands reader: %w", err), pushCloseErr, eventsCloseErr)
	}
	dlqProducer, err := kafkainfra.NewDeadLetterProducer(cfg.BrokerBrokers, cfg.TripCommandsDLQTopic)
	if err != nil {
		readerCloseErr := commandReader.Close()
		positionScanner.Stop()
		ticker.Stop()
		pushCloseErr := pushClient.Close()
		eventsCloseErr := tripEvents.Close()
		positionQueue.Close()
		pool.Close()
		_ = positionMetrics.Shutdown()
		return nil, errors.Join(fmt.Errorf("create trip commands DLQ producer: %w", err), readerCloseErr, pushCloseErr, eventsCloseErr)
	}
	commandConsumer, err := tripcommands.New(
		commandReader, dlqProducer, createUC, commandMetrics, cfg.ShutdownTimeout, logger,
	)
	if err != nil {
		commandCloseErr := errors.Join(commandReader.Close(), dlqProducer.Close())
		positionScanner.Stop()
		ticker.Stop()
		pushCloseErr := pushClient.Close()
		eventsCloseErr := tripEvents.Close()
		positionQueue.Close()
		pool.Close()
		_ = positionMetrics.Shutdown()
		return nil, errors.Join(fmt.Errorf("create trip commands consumer: %w", err), commandCloseErr, pushCloseErr, eventsCloseErr)
	}

	// gRPc
	grpcService := grpcserver.NewTripService(
		grpccreatehandler.New(createUC),
		grpcgethandler.New(getUC),
		grpcfinishhandler.New(finishUC),
		grpcpositioncreatehandler.New(createPositionUC, positionQueue),
		grpcpositiongethandler.New(getPositionsUC),
		grpcwatchpositions.New(getUC, positionStreams),
	)
	grpcSrv, err := grpcserver.NewServer(grpcService, logger)
	if err != nil {
		positionStreams.Close()
		positionScanner.Stop()
		ticker.Stop()
		pushCloseErr := pushClient.Close()
		eventsCloseErr := tripEvents.Close()
		commandCloseErr := commandConsumer.Close()
		positionQueue.Close()
		pool.Close()
		_ = positionMetrics.Shutdown()
		return nil, errors.Join(fmt.Errorf("create gRPC server: %w", err), pushCloseErr, eventsCloseErr, commandCloseErr)
	}

	// HTTP
	srv := httpserver.NewServer(
		createhandler.New(createUC),
		positioncreatehandler.New(createPositionUC, positionQueue),
		gethandler.New(getUC),
		positiongethandler.New(getPositionsUC),
		finishhandler.New(finishUC),
		httpidem.New(idemRepo, tx),
		pool,
		logger,
		httpMetrics,
		cfg.DatabaseQueryTimeout,
	)

	return &Container{
		cfg:             cfg,
		baseCtx:         context.WithoutCancel(ctx),
		pool:            pool,
		positionQueue:   positionQueue,
		positionScanner: positionScanner,
		positionPool:    positionPool,
		pushClient:      pushClient,
		tripEvents:      tripEvents,
		tripCommands:    commandConsumer,
		positionStreams: positionStreams,
		grpcServer:      grpcSrv,
		positionMetrics: positionMetrics,
		server: &http.Server{
			Addr:              cfg.HttpAddr,
			Handler:           srv.Handler(),
			ReadHeaderTimeout: cfg.HTTPReadHeaderTimeout,
			ReadTimeout:       cfg.HTTPReadTimeout,
			WriteTimeout:      cfg.HTTPWriteTimeout,
			IdleTimeout:       cfg.HTTPIdleTimeout,
		},
		shutdownOTel: shutdownOTel,
	}, nil
}

// Run запускает сервер и ждет отмены ctx, затем делает graceful shutdown.
func (c *Container) Run(ctx context.Context) error {
	grpcListener, err := net.Listen("tcp", c.cfg.GrpcAddr)
	if err != nil {
		return fmt.Errorf("listen gRPC on %s: %w", c.cfg.GrpcAddr, err)
	}

	serviceCtx := context.WithoutCancel(ctx)
	scannerCtx, cancelScanner := context.WithCancel(serviceCtx)
	defer cancelScanner()
	workersCtx, cancelWorkers := context.WithCancel(serviceCtx)
	defer cancelWorkers()
	commandsCtx, cancelCommands := context.WithCancel(serviceCtx)
	defer cancelCommands()

	scannerDone := make(chan struct{})
	go func() {
		defer close(scannerDone)
		c.positionScanner.Run(scannerCtx)
	}()
	poolDone := make(chan struct{})
	go func() {
		defer close(poolDone)
		c.positionPool.Run(workersCtx)
	}()

	errCh := make(chan error, 3)
	commandsDone := make(chan struct{})
	go func() {
		defer close(commandsDone)
		if err := c.tripCommands.Run(commandsCtx); err != nil {
			errCh <- fmt.Errorf("trip commands consumer: %w", err)
		}
	}()

	go func() {
		if err := c.server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()
	go func() {
		if err := c.grpcServer.Serve(grpcListener); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			errCh <- fmt.Errorf("gRPC server serve: %w", err)
		}
	}()

	var runErr error
	select {
	case err := <-errCh:
		runErr = fmt.Errorf("server listen error: %w", err)
	case <-ctx.Done():
	}

	shutdownCtx, cancel := context.WithTimeout(serviceCtx, c.cfg.ShutdownTimeout)
	c.shutdownCtx = shutdownCtx
	c.cancelShutdown = cancel

	cancelCommands()
	c.positionStreams.Close()
	var commandsErr error
	select {
	case <-commandsDone:
	case <-shutdownCtx.Done():
		commandsErr = fmt.Errorf("stop trip commands consumer: %w", shutdownCtx.Err())
	}

	shutdownErr := c.server.Shutdown(shutdownCtx)
	if shutdownErr != nil {
		shutdownErr = errors.Join(shutdownErr, c.server.Close())
	}

	grpcStopDone := make(chan struct{})
	go func() {
		c.grpcServer.GracefulStop()
		close(grpcStopDone)
	}()
	var grpcShutdownErr error
	select {
	case <-grpcStopDone:
	case <-shutdownCtx.Done():
		c.grpcServer.Stop()
		<-grpcStopDone
		grpcShutdownErr = fmt.Errorf("stop gRPC server: %w", shutdownCtx.Err())
	}

	cancelScanner()
	var scannerErr error
	select {
	case <-scannerDone:
	case <-shutdownCtx.Done():
		scannerErr = fmt.Errorf("stop position scanner: %w", shutdownCtx.Err())
	}
	c.positionScanner.Stop()
	c.positionStreams.Close()

	c.positionQueue.Close()
	var poolErr error
	if shutdownCtx.Err() != nil {
		poolErr = fmt.Errorf("drain position worker pool: %w", shutdownCtx.Err())
		cancelWorkers()
	} else {
		select {
		case <-poolDone:
		case <-shutdownCtx.Done():
			poolErr = fmt.Errorf("drain position worker pool: %w", shutdownCtx.Err())
			cancelWorkers()
		}
	}

	if shutdownCtx.Err() != nil && poolErr == nil {
		poolErr = fmt.Errorf("drain position worker pool: %w", shutdownCtx.Err())
	}

	return errors.Join(runErr, shutdownErr, grpcShutdownErr, scannerErr, poolErr, commandsErr)
}

// Close освобождает ресурсы.
func (c *Container) Close() error {
	if c.shutdownCtx == nil {
		c.shutdownCtx, c.cancelShutdown = context.WithTimeout(c.baseCtx, c.cfg.ShutdownTimeout)
	}
	ctx := c.shutdownCtx
	c.positionScanner.Stop()
	c.positionStreams.Close()
	c.positionQueue.Close()
	pushCloseErr := c.pushClient.Close()
	eventsCloseErr := c.tripEvents.Close()
	commandsCloseErr := c.tripCommands.Close()
	defer c.cancelShutdown()
	if ctx.Err() != nil {
		err := fmt.Errorf("shutdown deadline exceeded; forcing process exit: %w", ctx.Err())
		return errors.Join(err, pushCloseErr, eventsCloseErr, commandsCloseErr, c.positionMetrics.Shutdown(), c.shutdownOTel(ctx))
	}

	poolClosed := make(chan struct{})
	go func() {
		c.pool.Close()
		close(poolClosed)
	}()
	select {
	case <-poolClosed:
	case <-ctx.Done():
		err := fmt.Errorf("close database pool: %w", ctx.Err())
		return errors.Join(err, pushCloseErr, eventsCloseErr, commandsCloseErr, c.positionMetrics.Shutdown(), c.shutdownOTel(ctx))
	}

	return errors.Join(pushCloseErr, eventsCloseErr, commandsCloseErr, c.positionMetrics.Shutdown(), c.shutdownOTel(ctx))
}
