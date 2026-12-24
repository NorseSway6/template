package finish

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

func TestFinishTrip(t *testing.T) {
	t.Parallel()

	const tripID = "33333333-3333-3333-3333-333333333333"
	finishedAt := time.Date(2026, 12, 5, 11, 0, 0, 0, time.UTC)

	t.Run("success", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		uc := NewMockusecase(ctrl)
		uc.EXPECT().Do(gomock.Any(), tripID).Return(&domaintrip.Trip{
			ID:         tripID,
			UserID:     "11111111-1111-1111-1111-111111111111",
			DriverID:   "22222222-2222-2222-2222-222222222222",
			Status:     domaintrip.StatusCompleted,
			StartedAt:  finishedAt.Add(-time.Hour),
			FinishedAt: &finishedAt,
		}, nil)

		got, err := New(uc).FinishTrip(context.Background(), &tripv1.FinishTripRequest{TripId: tripID})
		if err != nil {
			t.Fatalf("FinishTrip() error = %v", err)
		}
		if got.GetId() != tripID || got.GetStatus() != tripv1.TripStatus_TRIP_STATUS_COMPLETED {
			t.Fatalf("FinishTrip() = %#v", got)
		}
		if got.GetFinishedAt().AsTime() != finishedAt {
			t.Fatalf("finished_at = %v, want %v", got.GetFinishedAt().AsTime(), finishedAt)
		}
	})

	t.Run("rejects malformed trip id", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		uc := NewMockusecase(ctrl)

		_, err := New(uc).FinishTrip(context.Background(), &tripv1.FinishTripRequest{TripId: "invalid"})
		if status.Code(err) != codes.InvalidArgument {
			t.Fatalf("status code = %s, want %s", status.Code(err), codes.InvalidArgument)
		}
	})

	t.Run("maps missing trip", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		uc := NewMockusecase(ctrl)
		uc.EXPECT().Do(gomock.Any(), tripID).Return(nil, domaintrip.ErrTripNotFound)

		_, err := New(uc).FinishTrip(context.Background(), &tripv1.FinishTripRequest{TripId: tripID})
		if status.Code(err) != codes.NotFound {
			t.Fatalf("status code = %s, want %s", status.Code(err), codes.NotFound)
		}
	})

	t.Run("maps completed trip", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		uc := NewMockusecase(ctrl)
		uc.EXPECT().Do(gomock.Any(), tripID).Return(nil, domaintrip.ErrTripCompleted)

		_, err := New(uc).FinishTrip(context.Background(), &tripv1.FinishTripRequest{TripId: tripID})
		if status.Code(err) != codes.FailedPrecondition {
			t.Fatalf("status code = %s, want %s", status.Code(err), codes.FailedPrecondition)
		}
	})

	t.Run("maps empty result to internal", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		uc := NewMockusecase(ctrl)
		uc.EXPECT().Do(gomock.Any(), tripID).Return(nil, nil)

		_, err := New(uc).FinishTrip(context.Background(), &tripv1.FinishTripRequest{TripId: tripID})
		if status.Code(err) != codes.Internal {
			t.Fatalf("status code = %s, want %s", status.Code(err), codes.Internal)
		}
	})
}
