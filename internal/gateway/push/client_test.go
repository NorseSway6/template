package push

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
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
