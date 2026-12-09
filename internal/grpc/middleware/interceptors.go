package middleware

import (
	"context"
	"fmt"
	"log/slog"
	"runtime/debug"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	grpccodes "google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/NorseSway6/template.git/internal/grpc/domainerror"
)

// metadataCarrier представляет обертку над metadata.MD, которая реализует интерфейс TextMapCarrier для OpenTelemetry.
type metadataCarrier metadata.MD

// serverStreamContext представляет собой обертку над grpc.ServerStream, которая позволяет изменять контекст.
type serverStreamContext struct {
	grpc.ServerStream
	ctx context.Context
}

// Recover перехватывает паники в gRPC-сервере и записывает подробности о них в лог.
func Recover(logger *slog.Logger) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (resp any, err error) {
		defer func() {
			if recovered := recover(); recovered != nil {
				logger.ErrorContext(ctx, "gRPC panic recovered",
					"method", info.FullMethod,
					"panic_type", fmt.Sprintf("%T", recovered),
					"stack", string(debug.Stack()),
				)
				resp = nil
				err = status.Error(grpccodes.Internal, "internal server error")
			}
		}()
		return handler(ctx, req)
	}
}

// Tracing добавляет трассировку OpenTelemetry к gRPC-серверу.
func Tracing() grpc.UnaryServerInterceptor {
	tracer := otel.Tracer("tripgo/grpc")
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if incoming, ok := metadata.FromIncomingContext(ctx); ok {
			ctx = otel.GetTextMapPropagator().Extract(ctx, metadataCarrier(incoming))
		}
		ctx, span := tracer.Start(ctx, info.FullMethod, trace.WithSpanKind(trace.SpanKindServer))
		defer span.End()

		span.SetAttributes(
			attribute.String("rpc.system", "grpc"),
			attribute.String("rpc.method", info.FullMethod),
		)
		resp, err := handler(ctx, req)
		span.SetAttributes(attribute.String("rpc.grpc.status_code", status.Code(err).String()))
		if err != nil {
			span.SetStatus(otelcodes.Error, status.Code(err).String())
		}
		return resp, err
	}
}

// RecoverStream перехватывает паники в server-streaming gRPC-методах.
func RecoverStream(logger *slog.Logger) grpc.StreamServerInterceptor {
	if logger == nil {
		logger = slog.Default()
	}
	return func(srv any, stream grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) (err error) {
		defer func() {
			if recovered := recover(); recovered != nil {
				logger.ErrorContext(stream.Context(), "gRPC stream panic recovered",
					"method", info.FullMethod,
					"panic_type", fmt.Sprintf("%T", recovered),
					"stack", string(debug.Stack()),
				)
				err = status.Error(grpccodes.Internal, "internal server error")
			}
		}()
		return handler(srv, stream)
	}
}

// TracingStream добавляет W3C tracing к server-streaming gRPC-методам.
func TracingStream() grpc.StreamServerInterceptor {
	tracer := otel.Tracer("tripgo/grpc")
	return func(srv any, stream grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		ctx := stream.Context()
		if incoming, ok := metadata.FromIncomingContext(ctx); ok {
			ctx = otel.GetTextMapPropagator().Extract(ctx, metadataCarrier(incoming))
		}
		ctx, span := tracer.Start(ctx, info.FullMethod, trace.WithSpanKind(trace.SpanKindServer))
		defer span.End()
		span.SetAttributes(
			attribute.String("rpc.system", "grpc"),
			attribute.String("rpc.method", info.FullMethod),
		)

		err := handler(srv, &serverStreamContext{ServerStream: stream, ctx: ctx})
		span.SetAttributes(attribute.String("rpc.grpc.status_code", status.Code(err).String()))
		if err != nil {
			span.SetStatus(otelcodes.Error, status.Code(err).String())
		}
		return err
	}
}

// Context возвращает контекст, связанный с server-streaming gRPC-методом.
func (s *serverStreamContext) Context() context.Context {
	return s.ctx
}

// Metrics собирает метрики OpenTelemetry для gRPC-сервера.
func Metrics(requests metric.Int64Counter, duration metric.Float64Histogram) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		start := time.Now()
		resp, err := handler(ctx, req)
		attrs := metric.WithAttributes(
			attribute.String("rpc.method", info.FullMethod),
			attribute.String("rpc.grpc.status_code", status.Code(err).String()),
		)
		requests.Add(ctx, 1, attrs)
		duration.Record(ctx, float64(time.Since(start).Milliseconds()), attrs)
		return resp, err
	}
}

// Logging добавляет логирование к gRPC-серверу.
func Logging(logger *slog.Logger) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		ctx = domainerror.WithLogger(ctx, logger)
		start := time.Now()
		resp, err := handler(ctx, req)
		code := status.Code(err)
		logger.InfoContext(ctx, "gRPC request handled",
			"method", info.FullMethod,
			"status", code.String(),
			"duration_ms", time.Since(start).Milliseconds(),
		)
		return resp, err
	}
}

// Get возвращает первое значение для данного ключа из metadata.MD.
func (c metadataCarrier) Get(key string) string {
	values := metadata.MD(c).Get(key)
	if len(values) == 0 {
		return ""
	}
	return values[0]
}

// Set устанавливает значение для данного ключа в metadata.MD.
func (c metadataCarrier) Set(key, value string) {
	metadata.MD(c).Set(key, value)
}

// Keys возвращает все ключи из metadata.MD.
func (c metadataCarrier) Keys() []string {
	keys := make([]string, 0, len(c))
	for key := range c {
		keys = append(keys, key)
	}
	return keys
}
