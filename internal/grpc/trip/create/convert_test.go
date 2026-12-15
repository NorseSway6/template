package create

import (
	"testing"
	"time"

	domaintrip "github.com/NorseSway6/template.git/internal/domain/trip"
	tripv1 "github.com/NorseSway6/template.git/internal/generated/trip/v1"
	"github.com/NorseSway6/template.git/internal/model"
)

func TestToInputConvertsCreateTripRequest(t *testing.T) {
	got := toInput(&tripv1.CreateTripRequest{
		UserId:   "11111111-1111-4111-8111-111111111111",
		DriverId: "22222222-2222-4222-8222-222222222222",
		StartPoint: &tripv1.Coordinates{
			Latitude: 59.9, Longitude: 30.3,
		},
		EndPoint: &tripv1.Coordinates{
			Latitude: 59.8, Longitude: 30.4,
		},
		Price: 1450,
	})
	want := model.CreateTripInput{
		UserID:   "11111111-1111-4111-8111-111111111111",
		DriverID: "22222222-2222-4222-8222-222222222222",
		StartPoint: domaintrip.Point{
			Latitude: 59.9, Longitude: 30.3,
		},
		EndPoint: domaintrip.Point{
			Latitude: 59.8, Longitude: 30.4,
		},
		Price: 1450,
	}
	if got != want {
		t.Errorf("toInput() = %#v, want %#v", got, want)
	}
}

func TestToProtoPreservesNilOptionalTimesAndZeroStart(t *testing.T) {
	got, err := toProto(&domaintrip.Trip{
		Status:    domaintrip.StatusActive,
		StartedAt: time.Time{},
	})
	if err != nil {
		t.Fatalf("toProto() error = %v", err)
	}
	if got.StartedAt == nil || !got.StartedAt.AsTime().Equal(time.Time{}) {
		t.Errorf("started_at = %v, want zero time", got.StartedAt)
	}
	if got.FinishedAt != nil || got.LastPositionAt != nil {
		t.Errorf("optional timestamps = finished %v, last position %v; want nil", got.FinishedAt, got.LastPositionAt)
	}
}
