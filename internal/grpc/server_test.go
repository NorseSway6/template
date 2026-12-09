package grpc

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"

	domaintrip "github.com/NorseSway6/template.git/internal/domain/trip"
	tripv1 "github.com/NorseSway6/template.git/internal/generated/trip/v1"
	tripget "github.com/NorseSway6/template.git/internal/grpc/trip/get"
)

type getTripUsecaseFunc func(context.Context, string) (*domaintrip.Trip, error)

func (f getTripUsecaseFunc) Do(ctx context.Context, id string) (*domaintrip.Trip, error) {
	return f(ctx, id)
}

func TestServerGetTrip(t *testing.T) {
	t.Parallel()

	const tripID = "33333333-3333-3333-3333-333333333333"
	startedAt := time.Date(2026, 12, 5, 10, 0, 0, 0, time.UTC)
	usecase := getTripUsecaseFunc(func(_ context.Context, id string) (*domaintrip.Trip, error) {
		if id != tripID {
			t.Errorf("trip id = %q, want %q", id, tripID)
		}
		return &domaintrip.Trip{
			ID:         tripID,
			UserID:     "11111111-1111-1111-1111-111111111111",
			DriverID:   "22222222-2222-2222-2222-222222222222",
			Status:     domaintrip.StatusActive,
			StartPoint: domaintrip.Point{Latitude: 59.9, Longitude: 30.3},
			EndPoint:   domaintrip.Point{Latitude: 59.8, Longitude: 30.4},
			StartedAt:  startedAt,
		}, nil
	})
	server, err := NewServer(
		tripget.New(usecase),
		slog.New(slog.NewTextHandler(io.Discard, nil)),
	)
	if err != nil {
		t.Fatalf("NewServer() error = %v", err)
	}

	listener := bufconn.Listen(1024 * 1024)
	serveDone := make(chan error, 1)
	go func() {
		serveDone <- server.Serve(listener)
	}()
	t.Cleanup(func() {
		server.Stop()
		_ = listener.Close()
		if err := <-serveDone; err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			t.Errorf("Serve() error = %v", err)
		}
	})

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	conn, err := grpc.NewClient(
		"passthrough:///bufnet",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) {
			return listener.Dial()
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("grpc.NewClient() error = %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })

	response, err := tripv1.NewTripServiceClient(conn).GetTrip(ctx, &tripv1.GetTripRequest{TripId: tripID})
	if err != nil {
		t.Fatalf("GetTrip() error = %v", err)
	}
	if response.GetId() != tripID || response.GetStartedAt().AsTime() != startedAt {
		t.Fatalf("GetTrip() response = %#v", response)
	}
}
