package get

import (
	"context"
	"testing"
	"time"

	"go.uber.org/mock/gomock"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	domaintrip "github.com/NorseSway6/template.git/internal/domain/trip"
	tripv1 "github.com/NorseSway6/template.git/internal/generated/trip/v1"
)

func TestListPositions(t *testing.T) {
	t.Parallel()

	const tripID = "33333333-3333-3333-3333-333333333333"
	recordedAt := time.Date(2026, 12, 5, 10, 5, 0, 0, time.UTC)

	t.Run("success", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		uc := NewMockusecase(ctrl)
		uc.EXPECT().Do(gomock.Any(), tripID).Return([]*domaintrip.Position{
			{
				ID:         "42",
				TripID:     tripID,
				CurPoint:   domaintrip.Point{Latitude: 59.9, Longitude: 30.3},
				RecordedAt: recordedAt,
			},
		}, nil)

		got, err := New(uc).ListPositions(context.Background(), &tripv1.ListPositionsRequest{TripId: tripID})
		if err != nil {
			t.Fatalf("ListPositions() error = %v", err)
		}
		if len(got.GetPositions()) != 1 {
			t.Fatalf("positions count = %d, want 1", len(got.GetPositions()))
		}
		position := got.GetPositions()[0]
		if position.GetId() != 42 || position.GetTripId() != tripID {
			t.Fatalf("position = %#v", position)
		}
		if position.GetCoordinates().GetLatitude() != 59.9 ||
			position.GetCoordinates().GetLongitude() != 30.3 ||
			position.GetRecordedAt().AsTime() != recordedAt {
			t.Fatalf("position fields = %#v", position)
		}
	})

	t.Run("rejects malformed trip id", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		uc := NewMockusecase(ctrl)

		_, err := New(uc).ListPositions(context.Background(), &tripv1.ListPositionsRequest{TripId: "invalid"})
		if status.Code(err) != codes.InvalidArgument {
			t.Fatalf("status code = %s, want %s", status.Code(err), codes.InvalidArgument)
		}
	})

	t.Run("maps missing trip", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		uc := NewMockusecase(ctrl)
		uc.EXPECT().Do(gomock.Any(), tripID).Return(nil, domaintrip.ErrTripNotFound)

		_, err := New(uc).ListPositions(context.Background(), &tripv1.ListPositionsRequest{TripId: tripID})
		if status.Code(err) != codes.NotFound {
			t.Fatalf("status code = %s, want %s", status.Code(err), codes.NotFound)
		}
	})

	t.Run("returns empty response for empty route", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		uc := NewMockusecase(ctrl)
		uc.EXPECT().Do(gomock.Any(), tripID).Return(nil, nil)

		got, err := New(uc).ListPositions(context.Background(), &tripv1.ListPositionsRequest{TripId: tripID})
		if err != nil {
			t.Fatalf("ListPositions() error = %v", err)
		}
		if len(got.GetPositions()) != 0 {
			t.Fatalf("positions count = %d, want 0", len(got.GetPositions()))
		}
	})

	t.Run("maps conversion error to internal", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		uc := NewMockusecase(ctrl)
		uc.EXPECT().Do(gomock.Any(), tripID).Return([]*domaintrip.Position{
			{ID: "not-an-int", TripID: tripID},
		}, nil)

		_, err := New(uc).ListPositions(context.Background(), &tripv1.ListPositionsRequest{TripId: tripID})
		if status.Code(err) != codes.Internal {
			t.Fatalf("status code = %s, want %s", status.Code(err), codes.Internal)
		}
		if status.Convert(err).Message() != "internal server error" {
			t.Fatalf("status message = %q", status.Convert(err).Message())
		}
	})
}
