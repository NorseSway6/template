package container

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"

	"google.golang.org/grpc"
)

// runtime содержит состояние запущенного сервиса и каналы для ожидания завершения его компонентов.
type runtime struct {
	serviceCtx     context.Context
	cancelScanner  context.CancelFunc
	cancelWorkers  context.CancelFunc
	cancelCommands context.CancelFunc
	scannerDone    chan struct{}
	poolDone       chan struct{}
	commandsDone   chan struct{}
	errs           chan error
}

// start запускает все компоненты сервиса и возвращает runtime для управления их жизненным циклом.
func (c *Container) start(ctx context.Context) (*runtime, error) {
	listener, err := net.Listen("tcp", c.cfg.GrpcAddr)
	if err != nil {
		return nil, fmt.Errorf("listen gRPC on %s: %w", c.cfg.GrpcAddr, err)
	}

	serviceCtx := context.WithoutCancel(ctx)
	scannerCtx, cancelScanner := context.WithCancel(serviceCtx)
	workersCtx, cancelWorkers := context.WithCancel(serviceCtx)
	commandsCtx, cancelCommands := context.WithCancel(serviceCtx)
	r := &runtime{
		serviceCtx:     serviceCtx,
		cancelScanner:  cancelScanner,
		cancelWorkers:  cancelWorkers,
		cancelCommands: cancelCommands,
		scannerDone:    make(chan struct{}),
		poolDone:       make(chan struct{}),
		commandsDone:   make(chan struct{}),
		errs:           make(chan error, 3),
	}

	go func() {
		defer close(r.scannerDone)
		c.positionScanner.Run(scannerCtx)
	}()
	go func() {
		defer close(r.poolDone)
		c.positionPool.Run(workersCtx)
	}()
	go func() {
		defer close(r.commandsDone)
		if err := c.tripCommands.Run(commandsCtx); err != nil {
			r.errs <- fmt.Errorf("trip commands consumer: %w", err)
		}
	}()
	go func() {
		if err := c.server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			r.errs <- err
		}
	}()
	go func() {
		if err := c.grpcServer.Serve(listener); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			r.errs <- fmt.Errorf("gRPC server serve: %w", err)
		}
	}()
	return r, nil
}

// wait ожидает завершения работы сервиса или отмены контекста.
func (r *runtime) wait(ctx context.Context) error {
	select {
	case err := <-r.errs:
		return fmt.Errorf("server listen error: %w", err)
	case <-ctx.Done():
		return nil
	}
}

// shutdown выполняет graceful shutdown всех компонентов сервиса.
func (c *Container) shutdown(r *runtime, runErr error) error {
	shutdownCtx, cancel := context.WithTimeout(r.serviceCtx, c.cfg.ShutdownTimeout)
	c.shutdownCtx = shutdownCtx
	c.cancelShutdown = cancel

	r.cancelCommands()
	c.positionStreams.Close()
	commandsErr := waitForShutdown(shutdownCtx, r.commandsDone, "stop trip commands consumer")
	if commandsErr != nil {
		c.tripCommands.Abort()
	}
	shutdownErr := c.shutdownHTTP(shutdownCtx)
	grpcShutdownErr := c.shutdownGRPC(shutdownCtx)

	r.cancelScanner()
	scannerErr := waitForShutdown(shutdownCtx, r.scannerDone, "stop position scanner")
	c.positionScanner.Stop()
	c.positionStreams.Close()
	poolErr := c.drainPositionWorkers(shutdownCtx, r)

	return errors.Join(runErr, shutdownErr, grpcShutdownErr, scannerErr, poolErr, commandsErr)
}

// waitForShutdown ожидает завершения работы компонента или отмены контекста.
func waitForShutdown(ctx context.Context, done <-chan struct{}, operation string) error {
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("%s: %w", operation, ctx.Err())
	}
}

// shutdownHTTP выполняет graceful shutdown HTTP сервера.
func (c *Container) shutdownHTTP(ctx context.Context) error {
	err := c.server.Shutdown(ctx)
	if err != nil {
		return errors.Join(err, c.server.Close())
	}
	return nil
}

// shutdownGRPC выполняет graceful shutdown gRPC сервера.
func (c *Container) shutdownGRPC(ctx context.Context) error {
	done := make(chan struct{})
	go func() {
		c.grpcServer.GracefulStop()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		c.grpcServer.Stop()
		<-done
		return fmt.Errorf("stop gRPC server: %w", ctx.Err())
	}
}

// drainPositionWorkers закрывает очередь позиций и ожидает завершения работы воркеров.
func (c *Container) drainPositionWorkers(ctx context.Context, r *runtime) error {
	c.positionQueue.Close()
	if ctx.Err() != nil {
		r.cancelWorkers()
		return fmt.Errorf("drain position worker pool: %w", ctx.Err())
	}
	if err := waitForShutdown(ctx, r.poolDone, "drain position worker pool"); err != nil {
		r.cancelWorkers()
		return err
	}
	if ctx.Err() != nil {
		return fmt.Errorf("drain position worker pool: %w", ctx.Err())
	}
	return nil
}
