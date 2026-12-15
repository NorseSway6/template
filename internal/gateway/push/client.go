package push

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	pushv1 "github.com/NorseSway6/template.git/internal/generated/push/v1"
)

// Client представляет собой клиент для взаимодействия с push-сервисом.
type Client struct {
	client   pushv1.PushServiceClient
	conn     *grpc.ClientConn
	timeout  time.Duration
	requests metric.Int64Counter
	duration metric.Float64Histogram
}

// New создает gRPC-клиент Push Service и переиспользуемое соединение.
func New(address string, timeout time.Duration) (*Client, error) {
	if strings.TrimSpace(address) == "" {
		return nil, fmt.Errorf("push service gRPC address is required")
	}
	if timeout <= 0 {
		return nil, fmt.Errorf("push service timeout must be positive, got %s", timeout)
	}

	requests, err := otel.Meter("tripgo/gateway/push").Int64Counter("tripgo.push.grpc_requests")
	if err != nil {
		return nil, fmt.Errorf("create push gRPC request metric: %w", err)
	}
	duration, err := otel.Meter("tripgo/gateway/push").Float64Histogram(
		"tripgo.push.grpc_request.duration",
		metric.WithUnit("s"),
	)
	if err != nil {
		return nil, fmt.Errorf("create push gRPC duration metric: %w", err)
	}

	conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, fmt.Errorf("create push service gRPC connection: %w", err)
	}

	return &Client{
		client:   pushv1.NewPushServiceClient(conn),
		conn:     conn,
		timeout:  timeout,
		requests: requests,
		duration: duration,
	}, nil
}

// RequestPosition отправляет запрос на получение позиции водителя для указанного tripID и driverID.
func (c *Client) RequestPosition(ctx context.Context, tripID, driverID string) error {
	if _, err := uuid.Parse(driverID); err != nil {
		return fmt.Errorf("parse push recipient ID: %w", err)
	}

	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	ctx, span := otel.Tracer("tripgo/gateway/push").Start(
		ctx,
		pushv1.PushService_SendPush_FullMethodName,
		trace.WithSpanKind(trace.SpanKindClient),
	)
	defer span.End()
	span.SetAttributes(
		attribute.String("rpc.system", "grpc"),
		attribute.String("rpc.method", pushv1.PushService_SendPush_FullMethodName),
	)
	ctx = injectTraceMetadata(ctx)
	startedAt := time.Now()
	_, err := c.client.SendPush(ctx, &pushv1.SendPushRequest{
		RequestId:   uuid.NewString(),
		RecipientId: driverID,
		Kind:        pushv1.PushKind_PUSH_KIND_REQUEST_POSITION,
		Data:        map[string]string{"trip_id": tripID},
	})
	code := status.Code(err)
	c.duration.Record(ctx, time.Since(startedAt).Seconds(),
		metric.WithAttributes(attribute.String("grpc.status_code", code.String())),
	)
	span.SetAttributes(attribute.String("rpc.grpc.status_code", code.String()))
	if err != nil {
		span.RecordError(err)
		span.SetStatus(otelcodes.Error, code.String())
	}
	c.requests.Add(ctx, 1, metric.WithAttributes(attribute.String("grpc.status_code", code.String())))
	if err != nil {
		return fmt.Errorf("push service SendPush failed with gRPC status %s: %w", code, err)
	}
	return nil
}

// injectTraceMetadata добавляет метаданные трассировки в контекст gRPC-запроса.
func injectTraceMetadata(ctx context.Context) context.Context {
	md, ok := metadata.FromOutgoingContext(ctx)
	if !ok {
		md = metadata.MD{}
	} else {
		md = md.Copy()
	}
	carrier := propagation.MapCarrier{}
	otel.GetTextMapPropagator().Inject(ctx, carrier)
	for key, value := range carrier {
		md.Set(key, value)
	}
	return metadata.NewOutgoingContext(ctx, md)
}

// Close закрывает соединение с Push Service.
func (c *Client) Close() error {
	if err := c.conn.Close(); err != nil {
		return fmt.Errorf("close push service gRPC connection: %w", err)
	}
	return nil
}
