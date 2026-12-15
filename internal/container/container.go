package container

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"sync"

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
	defer c.cancelShutdown()

	closeTasks := []func() error{
		c.pushClient.Close,
		c.tripEvents.Close,
		c.tripCommands.Close,
		func() error {
			c.pool.Close()
			return nil
		},
		c.positionMetrics.Shutdown,
		func() error { return c.shutdownOTel(ctx) },
	}
	taskErrors := make(chan error, len(closeTasks))
	var closeGroup sync.WaitGroup
	closeGroup.Add(len(closeTasks))
	for _, closeTask := range closeTasks {
		go func(closeTask func() error) {
			defer closeGroup.Done()
			taskErrors <- closeTask()
		}(closeTask)
	}
	allClosed := make(chan struct{})
	go func() {
		closeGroup.Wait()
		close(allClosed)
	}()

	var closeErr error
	remaining := len(closeTasks)
	select {
	case <-allClosed:
		for range remaining {
			closeErr = errors.Join(closeErr, <-taskErrors)
		}
		return closeErr
	case <-ctx.Done():
		return errors.Join(
			fmt.Errorf("shutdown deadline exceeded; forcing process exit: %w", ctx.Err()),
			closeErr,
		)
	}
}
