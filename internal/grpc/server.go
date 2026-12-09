package grpc

import (
	"fmt"
	"log/slog"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"
	"google.golang.org/grpc"
	health "google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/reflection"

	tripv1 "github.com/NorseSway6/template.git/internal/generated/trip/v1"
	"github.com/NorseSway6/template.git/internal/grpc/middleware"
)

// NewServer создает gRPC-сервер, регистрирует TripService, а также включает health checks и механизм рефлексии.
func NewServer(service tripService, logger *slog.Logger) (*grpc.Server, error) {
	if logger == nil {
		logger = slog.Default()
	}

	meter := otel.Meter("tripgo/grpc")
	requests, err := meter.Int64Counter("tripgo.grpc.requests")
	if err != nil {
		return nil, fmt.Errorf("create gRPC request counter: %w", err)
	}
	duration, err := meter.Float64Histogram("tripgo.grpc.request.duration", metric.WithUnit("ms"))
	if err != nil {
		return nil, fmt.Errorf("create gRPC request duration histogram: %w", err)
	}

	server := grpc.NewServer(grpc.ChainUnaryInterceptor(
		middleware.Recover(logger),
		middleware.Tracing(),
		middleware.Logging(logger),
		middleware.Metrics(requests, duration),
	), grpc.ChainStreamInterceptor(
		middleware.RecoverStream(logger),
		middleware.TracingStream(),
	))
	tripv1.RegisterTripServiceServer(server, service)

	healthServer := health.NewServer()
	healthServer.SetServingStatus("", healthpb.HealthCheckResponse_SERVING)
	healthServer.SetServingStatus("tripgo.trip.v1.TripService", healthpb.HealthCheckResponse_SERVING)
	healthpb.RegisterHealthServer(server, healthServer)
	reflection.Register(server)

	return server, nil
}
