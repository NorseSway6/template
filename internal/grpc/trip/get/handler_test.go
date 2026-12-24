package get

import (
	"context"
	"errors"
	"testing"
	"time"

	"go.uber.org/mock/gomock"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	domaintrip "github.com/NorseSway6/template.git/internal/domain/trip"
	tripv1 "github.com/NorseSway6/template.git/internal/generated/trip/v1"
)

func TestGetTrip(t *testing.T) {
	t.Parallel()

	const tripID = "33333333-3333-3333-3333-333333333333"
	startedAt := time.Date(2026, 12, 5, 10, 0, 0, 0, time.UTC)

	t.Run("success", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		uc := NewMockusecase(ctrl)
		uc.EXPECT().Do(gomock.Any(), tripID).Return(&domaintrip.Trip{
			ID:       tripID,
			UserID:   "11111111-1111-1111-1111-111111111111",
			DriverID: "22222222-2222-2222-2222-222222222222",
			Status:   domaintrip.StatusActive,
			Price:    1200,
			StartPoint: domaintrip.Point{
				Latitude: 59.9, Longitude: 30.3,
			},
			EndPoint: domaintrip.Point{
				Latitude: 59.8, Longitude: 30.4,
			},
			StartedAt: startedAt,
		}, nil)

		got, err := New(uc).GetTrip(context.Background(), &tripv1.GetTripRequest{TripId: tripID})
		if err != nil {
			t.Fatalf("GetTrip() error = %v", err)
		}
		if got.GetId() != tripID || got.GetStatus() != tripv1.TripStatus_TRIP_STATUS_ACTIVE {
			t.Fatalf("GetTrip() = %#v", got)
		}
		if got.GetStartedAt().AsTime() != startedAt ||
			got.GetStartPoint().GetLatitude() != 59.9 ||
			got.GetEndPoint().GetLongitude() != 30.4 {
			t.Fatalf("GetTrip() fields = %#v", got)
		}
	})

	t.Run("rejects nil request", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		uc := NewMockusecase(ctrl)

		_, err := New(uc).GetTrip(context.Background(), nil)
		if status.Code(err) != codes.InvalidArgument {
			t.Fatalf("status code = %s, want %s", status.Code(err), codes.InvalidArgument)
		}
	})

	t.Run("rejects malformed trip id", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		uc := NewMockusecase(ctrl)

		_, err := New(uc).GetTrip(context.Background(), &tripv1.GetTripRequest{TripId: "invalid"})
		if status.Code(err) != codes.InvalidArgument {
			t.Fatalf("status code = %s, want %s", status.Code(err), codes.InvalidArgument)
		}
	})

	t.Run("maps missing trip", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		uc := NewMockusecase(ctrl)
		uc.EXPECT().Do(gomock.Any(), tripID).Return(nil, domaintrip.ErrTripNotFound)

		_, err := New(uc).GetTrip(context.Background(), &tripv1.GetTripRequest{TripId: tripID})
		if status.Code(err) != codes.NotFound {
			t.Fatalf("status code = %s, want %s", status.Code(err), codes.NotFound)
		}
	})

	t.Run("hides internal error details", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		uc := NewMockusecase(ctrl)
		uc.EXPECT().Do(gomock.Any(), tripID).Return(nil, errors.New("database details"))

		_, err := New(uc).GetTrip(context.Background(), &tripv1.GetTripRequest{TripId: tripID})
		if status.Code(err) != codes.Internal {
			t.Fatalf("status code = %s, want %s", status.Code(err), codes.Internal)
		}
		if status.Convert(err).Message() != "internal server error" {
			t.Fatalf("status message = %q", status.Convert(err).Message())
		}
	})
}
