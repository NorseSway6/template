package domainerror

import (
	"context"
	"errors"
	"log/slog"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/NorseSway6/template.git/internal/domain/trip"
)

type loggerContextKey struct{}

// WithLogger добавляет логгер gRPC-запроса в контекст.
func WithLogger(ctx context.Context, logger *slog.Logger) context.Context {
	return context.WithValue(ctx, loggerContextKey{}, logger)
}

// Problem преобразует доменную ошибку в gRPC status.
func Problem(err error) *status.Status {
	var validationErr *trip.ValidationError

	switch {
	case errors.As(err, &validationErr):
		return status.New(codes.InvalidArgument, validationErr.Error())
	case errors.Is(err, trip.ErrTripNotFound):
		return status.New(codes.NotFound, "trip was not found")
	case errors.Is(err, trip.ErrTripCompleted):
		return status.New(codes.FailedPrecondition, "trip is completed")
	case errors.Is(err, trip.ErrDriverBusy):
		return status.New(codes.AlreadyExists, "driver already has an active trip")
	default:
		return status.New(codes.Internal, "internal server error")
	}
}

// WriteError записывает ошибку в ответ.
func WriteError(ctx context.Context, err error) error {
	response := Problem(err)
	if response.Code() == codes.Internal {
		if logger, ok := ctx.Value(loggerContextKey{}).(*slog.Logger); ok && logger != nil {
			logger.ErrorContext(ctx, "request failed",
				"error", err,
				"status", response.Code().String(),
			)
		}
	}
	return response.Err()
}
