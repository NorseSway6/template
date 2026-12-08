package create

import (
	"context"
	"testing"
	"time"

	"go.uber.org/mock/gomock"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	domaintrip "github.com/NorseSway6/template.git/internal/domain/trip"
	tripv1 "github.com/NorseSway6/template.git/internal/generated/trip/v1"
	"github.com/NorseSway6/template.git/internal/model"
)

func TestAddPosition(t *testing.T) {
	t.Parallel()

	const tripID = "33333333-3333-3333-3333-333333333333"
	recordedAt := time.Date(2026, 12, 5, 10, 5, 0, 0, time.UTC)
	request := &tripv1.AddPositionRequest{
		TripId: tripID,
		Coordinates: &tripv1.Coordinates{
			Latitude:  59.9,
			Longitude: 30.3,
		},
		RecordedAt: timestamppb.New(recordedAt),
	}

	t.Run("success saves position and cancels queued push", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		uc := NewMockusecase(ctrl)
		cancel := NewMockqueueCanceller(ctrl)
		uc.EXPECT().Do(gomock.Any(), model.CreatePositionInput{
			TripID:       tripID,
			CurrentPoint: domaintrip.Point{Latitude: 59.9, Longitude: 30.3},
			RecordedAt:   recordedAt,
		}).Return(&domaintrip.Position{
			ID: "42", TripID: tripID,
			CurPoint:   domaintrip.Point{Latitude: 59.9, Longitude: 30.3},
			RecordedAt: recordedAt,
		}, nil)
		cancel.EXPECT().Cancel(tripID)

		got, err := New(uc, cancel).AddPosition(context.Background(), request)
		if err != nil {
			t.Fatalf("AddPosition() error = %v", err)
		}
		if got.GetId() != 42 || got.GetTripId() != tripID {
			t.Fatalf("AddPosition() = %#v", got)
		}
		if got.GetCoordinates().GetLatitude() != 59.9 || got.GetRecordedAt().AsTime() != recordedAt {
			t.Fatalf("AddPosition() fields = %#v", got)
		}
	})

	t.Run("requires coordinates and timestamp", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		uc := NewMockusecase(ctrl)
		cancel := NewMockqueueCanceller(ctrl)

		_, err := New(uc, cancel).AddPosition(context.Background(), &tripv1.AddPositionRequest{TripId: tripID})
		if status.Code(err) != codes.InvalidArgument {
			t.Fatalf("status code = %s, want %s", status.Code(err), codes.InvalidArgument)
		}
	})

	t.Run("rejects invalid timestamp", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		uc := NewMockusecase(ctrl)
		cancel := NewMockqueueCanceller(ctrl)
		invalidTimestamp := &timestamppb.Timestamp{Seconds: 253402300800}

		_, err := New(uc, cancel).AddPosition(context.Background(), &tripv1.AddPositionRequest{
			TripId: tripID,
			Coordinates: &tripv1.Coordinates{
				Latitude: 59.9, Longitude: 30.3,
			},
			RecordedAt: invalidTimestamp,
		})
		if status.Code(err) != codes.InvalidArgument {
			t.Fatalf("status code = %s, want %s", status.Code(err), codes.InvalidArgument)
		}
	})

	t.Run("does not cancel queue when usecase fails", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		uc := NewMockusecase(ctrl)
		cancel := NewMockqueueCanceller(ctrl)
		uc.EXPECT().Do(gomock.Any(), gomock.Any()).Return(nil, domaintrip.ErrTripCompleted)

		_, err := New(uc, cancel).AddPosition(context.Background(), request)
		if status.Code(err) != codes.FailedPrecondition {
			t.Fatalf("status code = %s, want %s", status.Code(err), codes.FailedPrecondition)
		}
	})

	t.Run("maps missing trip", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		uc := NewMockusecase(ctrl)
		cancel := NewMockqueueCanceller(ctrl)
		uc.EXPECT().Do(gomock.Any(), gomock.Any()).Return(nil, domaintrip.ErrTripNotFound)

		_, err := New(uc, cancel).AddPosition(context.Background(), request)
		if status.Code(err) != codes.NotFound {
			t.Fatalf("status code = %s, want %s", status.Code(err), codes.NotFound)
		}
	})

	t.Run("maps empty result to internal", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		uc := NewMockusecase(ctrl)
		cancel := NewMockqueueCanceller(ctrl)
		uc.EXPECT().Do(gomock.Any(), gomock.Any()).Return(nil, nil)

		_, err := New(uc, cancel).AddPosition(context.Background(), request)
		if status.Code(err) != codes.Internal {
			t.Fatalf("status code = %s, want %s", status.Code(err), codes.Internal)
		}
	})
}
