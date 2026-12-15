package push

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	pushv1 "github.com/NorseSway6/template.git/internal/generated/push/v1"
)

type testPushServer struct {
	pushv1.UnimplementedPushServiceServer
	sendPush func(context.Context, *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error)
}

func (s *testPushServer) SendPush(ctx context.Context, request *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
	return s.sendPush(ctx, request)
}

func startPushServer(t *testing.T, implementation pushv1.PushServiceServer) string {
	t.Helper()

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen() error = %v", err)
	}
	server := grpc.NewServer()
	pushv1.RegisterPushServiceServer(server, implementation)
	go func() {
		_ = server.Serve(listener)
	}()
	t.Cleanup(func() {
		server.Stop()
		_ = listener.Close()
	})
	return listener.Addr().String()
}

func TestRequestPositionSendsExpectedPush(t *testing.T) {
	driverID := uuid.NewString()
	server := &testPushServer{
		sendPush: func(_ context.Context, request *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
			if _, err := uuid.Parse(request.GetRequestId()); err != nil {
				t.Errorf("request_id = %q, want UUID", request.GetRequestId())
			}
			if request.GetRecipientId() != driverID {
				t.Errorf("recipient_id = %q, want %q", request.GetRecipientId(), driverID)
			}
			if request.GetKind() != pushv1.PushKind_PUSH_KIND_REQUEST_POSITION {
				t.Errorf("kind = %v, want PUSH_KIND_REQUEST_POSITION", request.GetKind())
			}
			if request.GetData()["trip_id"] != "trip-123" {
				t.Errorf("data = %v, want trip_id trip-123", request.GetData())
			}
			return &pushv1.SendPushResponse{}, nil
		},
	}
	client, err := New(startPushServer(t, server), time.Second)
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })

	if err := client.RequestPosition(context.Background(), "trip-123", driverID); err != nil {
		t.Fatalf("RequestPosition() error = %v", err)
	}
}

func TestRequestPositionPropagatesW3CTraceContext(t *testing.T) {
	previousProvider := otel.GetTracerProvider()
	previousPropagator := otel.GetTextMapPropagator()
	provider := sdktrace.NewTracerProvider()
	otel.SetTracerProvider(provider)
	otel.SetTextMapPropagator(propagation.TraceContext{})
	t.Cleanup(func() {
		otel.SetTracerProvider(previousProvider)
		otel.SetTextMapPropagator(previousPropagator)
		_ = provider.Shutdown(context.Background())
	})

	parent := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    trace.TraceID{1, 3, 5, 7, 9, 11, 13, 15, 2, 4, 6, 8, 10, 12, 14, 16},
		SpanID:     trace.SpanID{2, 4, 6, 8, 10, 12, 14, 16},
		TraceFlags: trace.FlagsSampled,
		Remote:     true,
	})
	received := make(chan metadata.MD, 1)
	server := &testPushServer{
		sendPush: func(ctx context.Context, _ *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
			md, _ := metadata.FromIncomingContext(ctx)
			received <- md
			return &pushv1.SendPushResponse{}, nil
		},
	}
	client, err := New(startPushServer(t, server), time.Second)
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })

	ctx := trace.ContextWithRemoteSpanContext(context.Background(), parent)
	if err := client.RequestPosition(ctx, "trip-123", uuid.NewString()); err != nil {
		t.Fatalf("RequestPosition() error = %v", err)
	}
	md := <-received
	carrier := propagation.MapCarrier{}
	if traceparent := md.Get("traceparent"); len(traceparent) > 0 {
		carrier["traceparent"] = traceparent[0]
	}
	propagated := trace.SpanContextFromContext(otel.GetTextMapPropagator().Extract(context.Background(), carrier))
	if !propagated.IsValid() {
		t.Fatal("gRPC request has no valid W3C trace context")
	}
	if propagated.TraceID() != parent.TraceID() {
		t.Errorf("gRPC trace ID = %s, want parent trace ID %s", propagated.TraceID(), parent.TraceID())
	}
	if propagated.SpanID() == parent.SpanID() {
		t.Error("gRPC client span was not propagated as the request parent")
	}
}

func TestRequestPositionReturnsGRPCStatus(t *testing.T) {
	for _, code := range []codes.Code{codes.Unavailable, codes.ResourceExhausted} {
		t.Run(code.String(), func(t *testing.T) {
			server := &testPushServer{
				sendPush: func(context.Context, *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
					return nil, status.Error(code, "push service error")
				},
			}
			client, err := New(startPushServer(t, server), time.Second)
			if err != nil {
				t.Fatalf("New() error = %v", err)
			}
			t.Cleanup(func() { _ = client.Close() })

			err = client.RequestPosition(context.Background(), "trip-123", uuid.NewString())
			if status.Code(err) != code {
				t.Errorf("RequestPosition() status = %s, want %s (error: %v)", status.Code(err), code, err)
			}
		})
	}
}

func TestRequestPositionDurationIncludesGRPCStatus(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	previousProvider := otel.GetMeterProvider()
	otel.SetMeterProvider(provider)
	t.Cleanup(func() {
		otel.SetMeterProvider(previousProvider)
		_ = provider.Shutdown(context.Background())
	})

	server := &testPushServer{
		sendPush: func(context.Context, *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
			return nil, status.Error(codes.Unavailable, "push service unavailable")
		},
	}
	client, err := New(startPushServer(t, server), time.Second)
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })

	_ = client.RequestPosition(context.Background(), "trip-123", uuid.NewString())

	var data metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &data); err != nil {
		t.Fatalf("Collect() error = %v", err)
	}
	for _, scope := range data.ScopeMetrics {
		for _, instrument := range scope.Metrics {
			if instrument.Name != "tripgo.push.grpc_request.duration" {
				continue
			}
			histogram, ok := instrument.Data.(metricdata.Histogram[float64])
			if !ok {
				t.Fatalf("metric data = %T, want float64 histogram", instrument.Data)
			}
			if len(histogram.DataPoints) != 1 {
				t.Fatalf("data points = %d, want 1", len(histogram.DataPoints))
			}
			if got, _ := histogram.DataPoints[0].Attributes.Value(attribute.Key("grpc.status_code")); got.AsString() != codes.Unavailable.String() {
				t.Errorf("grpc.status_code attribute = %q, want %s", got.AsString(), codes.Unavailable)
			}
			return
		}
	}
	t.Fatal("Push gRPC duration metric was not recorded")
}

func TestRequestPositionHonorsTimeout(t *testing.T) {
	server := &testPushServer{
		sendPush: func(ctx context.Context, _ *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
			<-ctx.Done()
			return nil, status.Error(codes.DeadlineExceeded, ctx.Err().Error())
		},
	}
	client, err := New(startPushServer(t, server), 20*time.Millisecond)
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })

	err = client.RequestPosition(context.Background(), "trip-123", uuid.NewString())
	if status.Code(err) != codes.DeadlineExceeded {
		t.Errorf("RequestPosition() status = %s, want DeadlineExceeded (error: %v)", status.Code(err), err)
	}
}

func TestNewRejectsInvalidConfiguration(t *testing.T) {
	for _, test := range []struct {
		name    string
		address string
		timeout time.Duration
	}{
		{name: "empty address", address: " ", timeout: time.Second},
		{name: "non-positive timeout", address: "localhost:24905", timeout: 0},
	} {
		t.Run(test.name, func(t *testing.T) {
			if _, err := New(test.address, test.timeout); err == nil {
				t.Fatal("New() error = nil, want configuration error")
			}
		})
	}
}
