package watch

import (
	"context"
	"errors"
	"testing"
	"time"

	"go.uber.org/goleak"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	domaintrip "github.com/NorseSway6/template.git/internal/domain/trip"
	tripv1 "github.com/NorseSway6/template.git/internal/generated/trip/v1"
	"github.com/NorseSway6/template.git/internal/positionstream"
)

const watchTestTripID = "33333333-3333-4333-8333-333333333333"

type lookupFunc func(context.Context, string) (*domaintrip.Trip, error)

func (f lookupFunc) Do(ctx context.Context, tripID string) (*domaintrip.Trip, error) {
	return f(ctx, tripID)
}

type testStream struct {
	ctx       context.Context
	send      func(*tripv1.Position) error
	sent      chan *tripv1.Position
	sendError error
}

func newTestStream(ctx context.Context) *testStream {
	return &testStream{ctx: ctx, sent: make(chan *tripv1.Position, 32)}
}

func (s *testStream) Send(position *tripv1.Position) error {
	if s.send != nil {
		return s.send(position)
	}
	s.sent <- position
	return s.sendError
}

func (s *testStream) SetHeader(metadata.MD) error  { return nil }
func (s *testStream) SendHeader(metadata.MD) error { return nil }
func (s *testStream) SetTrailer(metadata.MD)       {}
func (s *testStream) Context() context.Context     { return s.ctx }
func (s *testStream) SendMsg(any) error            { return nil }
func (s *testStream) RecvMsg(any) error            { return nil }

var _ grpc.ServerStreamingServer[tripv1.Position] = (*testStream)(nil)

func TestWatchTripPositionsStreamsSavedCoordinates(t *testing.T) {
	hub := positionstream.New()
	lookupCalled := make(chan struct{})
	handler := New(lookupFunc(func(_ context.Context, tripID string) (*domaintrip.Trip, error) {
		if tripID != watchTestTripID {
			t.Errorf("tripID = %q, want %q", tripID, watchTestTripID)
		}
		close(lookupCalled)
		return &domaintrip.Trip{ID: tripID, Status: domaintrip.StatusActive}, nil
	}), hub)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stream := newTestStream(ctx)
	done := make(chan error, 1)
	go func() {
		done <- handler.WatchTripPositions(&tripv1.WatchTripPositionsRequest{TripId: watchTestTripID}, stream)
	}()
	select {
	case <-lookupCalled:
	case <-time.After(time.Second):
		t.Fatal("trip lookup was not called")
	}

	hub.Publish(&domaintrip.Position{
		ID: "17", TripID: watchTestTripID,
		CurPoint:   domaintrip.Point{Latitude: 59.9, Longitude: 30.3},
		RecordedAt: time.Date(2026, 12, 8, 10, 0, 0, 0, time.UTC),
	})
	select {
	case position := <-stream.sent:
		if position.GetId() != 17 || position.GetTripId() != watchTestTripID ||
			position.GetCoordinates().GetLatitude() != 59.9 {
			t.Fatalf("streamed position = %#v", position)
		}
	case <-time.After(time.Second):
		t.Fatal("subscriber did not receive saved coordinate")
	}

	hub.CloseTrip(watchTestTripID)
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("WatchTripPositions() error = %v, want nil after finish", err)
		}
	case <-time.After(time.Second):
		t.Fatal("stream did not close after trip finished")
	}
	hub.Close()
}

func TestWatchTripPositionsRejectsSlowClient(t *testing.T) {
	hub := positionstream.New()
	lookupCalled := make(chan struct{})
	handler := New(lookupFunc(func(_ context.Context, tripID string) (*domaintrip.Trip, error) {
		close(lookupCalled)
		return &domaintrip.Trip{ID: tripID, Status: domaintrip.StatusActive}, nil
	}), hub)

	ctx, cancel := context.WithCancel(context.Background())
	stream := newTestStream(ctx)
	sendStarted := make(chan struct{})
	sendExited := make(chan struct{})
	stream.send = func(*tripv1.Position) error {
		close(sendStarted)
		<-ctx.Done()
		close(sendExited)
		return ctx.Err()
	}
	done := make(chan error, 1)
	go func() {
		done <- handler.WatchTripPositions(&tripv1.WatchTripPositionsRequest{TripId: watchTestTripID}, stream)
	}()
	select {
	case <-lookupCalled:
	case <-time.After(time.Second):
		t.Fatal("trip lookup was not called")
	}

	hub.Publish(&domaintrip.Position{TripID: watchTestTripID, ID: "1"})
	select {
	case <-sendStarted:
	case <-time.After(time.Second):
		t.Fatal("stream sender did not start")
	}
	for i := 0; i < 17; i++ {
		hub.Publish(&domaintrip.Position{TripID: watchTestTripID, ID: "queued"})
	}

	select {
	case err := <-done:
		if status.Code(err) != codes.ResourceExhausted {
			t.Fatalf("WatchTripPositions() error = %v, want ResourceExhausted", err)
		}
	case <-time.After(time.Second):
		t.Fatal("slow subscriber stream was not terminated")
	}
	cancel()
	select {
	case <-sendExited:
	case <-time.After(time.Second):
		t.Fatal("blocked stream sender did not stop after client cancellation")
	}
	hub.Close()
	goleak.VerifyNone(t)
}

func TestWatchTripPositionsReturnsLookupError(t *testing.T) {
	hub := positionstream.New()
	wantErr := errors.New("database unavailable")
	handler := New(lookupFunc(func(context.Context, string) (*domaintrip.Trip, error) {
		return nil, wantErr
	}), hub)
	stream := newTestStream(context.Background())

	err := handler.WatchTripPositions(&tripv1.WatchTripPositionsRequest{TripId: watchTestTripID}, stream)
	if status.Code(err) != codes.Internal {
		t.Fatalf("WatchTripPositions() status = %s, want %s", status.Code(err), codes.Internal)
	}
	hub.Close()
}
