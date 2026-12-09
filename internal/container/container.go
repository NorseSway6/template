package container

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"

	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"

	"github.com/NorseSway6/template.git/internal/config"
	tripcommands "github.com/NorseSway6/template.git/internal/consumer/tripcommands"
	pushgateway "github.com/NorseSway6/template.git/internal/gateway/push"
	kafkainfra "github.com/NorseSway6/template.git/internal/infra/kafka"
	"github.com/NorseSway6/template.git/internal/infra/telemetry"
	"github.com/NorseSway6/template.git/internal/positionstream"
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

// New создает контейнер с зависимостями сервиса.
func New(ctx context.Context, cfg config.Config, logger *slog.Logger, shutdownOTel func(context.Context) error) (*Container, error) {
	if logger == nil {
		logger = slog.Default()
	}

	deps, err := newDependencies(ctx, cfg, logger)
	if err != nil {
		return nil, err
	}

	container, err := newContainer(ctx, cfg, logger, shutdownOTel, deps)
	if err != nil {
		return nil, errors.Join(err, deps.close())
	}
	return container, nil
}

// Run запускает сервер и ждет отмены ctx, затем делает graceful shutdown.
func (c *Container) Run(ctx context.Context) error {
	runtime, err := c.start(ctx)
	if err != nil {
		return err
	}
	runErr := runtime.wait(ctx)
	return c.shutdown(runtime, runErr)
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
