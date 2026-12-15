package create

import (
	"context"
	"testing"
	"time"

	"go.uber.org/mock/gomock"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	domaintrip "github.com/NorseSway6/template.git/internal/domain/trip"
	tripv1 "github.com/NorseSway6/template.git/internal/generated/trip/v1"
	"github.com/NorseSway6/template.git/internal/model"
)

func TestCreateTrip(t *testing.T) {
	t.Parallel()

	const (
		userID   = "11111111-1111-1111-1111-111111111111"
		driverID = "22222222-2222-2222-2222-222222222222"
		tripID   = "33333333-3333-3333-3333-333333333333"
	)
	startedAt := time.Date(2026, 12, 5, 10, 0, 0, 0, time.UTC)
	request := &tripv1.CreateTripRequest{
		UserId:   userID,
		DriverId: driverID,
		StartPoint: &tripv1.Coordinates{
			Latitude:  59.9,
			Longitude: 30.3,
		},
		EndPoint: &tripv1.Coordinates{
			Latitude:  59.8,
			Longitude: 30.4,
		},
		Price: 1200,
	}

	t.Run("success", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		uc := NewMockusecase(ctrl)
		uc.EXPECT().Do(gomock.Any(), model.CreateTripInput{
			UserID: userID, DriverID: driverID,
			StartPoint: domaintrip.Point{Latitude: 59.9, Longitude: 30.3},
			EndPoint:   domaintrip.Point{Latitude: 59.8, Longitude: 30.4},
			Price:      1200,
		}).Return(&domaintrip.Trip{
			ID: tripID, UserID: userID, DriverID: driverID,
			Status: domaintrip.StatusActive, Price: 1200,
			StartPoint: domaintrip.Point{Latitude: 59.9, Longitude: 30.3},
			EndPoint:   domaintrip.Point{Latitude: 59.8, Longitude: 30.4},
			StartedAt:  startedAt,
		}, nil)

		got, err := New(uc).CreateTrip(context.Background(), request)
		if err != nil {
			t.Fatalf("CreateTrip() error = %v", err)
		}
		if got.GetId() != tripID || got.GetStatus() != tripv1.TripStatus_TRIP_STATUS_ACTIVE {
			t.Fatalf("CreateTrip() = %#v", got)
		}
		if got.GetStartedAt().AsTime() != startedAt || got.GetPrice() != 1200 {
			t.Fatalf("CreateTrip() fields = %#v", got)
		}
	})

	t.Run("requires points", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		uc := NewMockusecase(ctrl)

		_, err := New(uc).CreateTrip(context.Background(), &tripv1.CreateTripRequest{
			UserId:   userID,
			DriverId: driverID,
		})
		if status.Code(err) != codes.InvalidArgument {
			t.Fatalf("status code = %s, want %s", status.Code(err), codes.InvalidArgument)
		}
	})

	t.Run("maps usecase error", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		uc := NewMockusecase(ctrl)
		uc.EXPECT().Do(gomock.Any(), gomock.Any()).Return(nil, domaintrip.ErrDriverBusy)

		_, err := New(uc).CreateTrip(context.Background(), request)
		if status.Code(err) != codes.AlreadyExists {
			t.Fatalf("status code = %s, want %s", status.Code(err), codes.AlreadyExists)
		}
	})

	t.Run("maps empty result to internal", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		uc := NewMockusecase(ctrl)
		uc.EXPECT().Do(gomock.Any(), gomock.Any()).Return(nil, nil)

		_, err := New(uc).CreateTrip(context.Background(), request)
		if status.Code(err) != codes.Internal {
			t.Fatalf("status code = %s, want %s", status.Code(err), codes.Internal)
		}
	})
}
