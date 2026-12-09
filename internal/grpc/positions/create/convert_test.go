package create

import (
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	domaintrip "github.com/NorseSway6/template.git/internal/domain/trip"
	tripv1 "github.com/NorseSway6/template.git/internal/generated/trip/v1"
	"github.com/NorseSway6/template.git/internal/model"
)

func TestToInputConvertsAddPositionRequest(t *testing.T) {
	recordedAt := time.Time{}
	got := toInput(&tripv1.AddPositionRequest{
		TripId: "33333333-3333-3333-3333-333333333333",
		Coordinates: &tripv1.Coordinates{
			Latitude:  59.9,
			Longitude: 30.3,
		},
		RecordedAt: timestamppb.New(recordedAt),
	})
	want := model.CreatePositionInput{
		TripID:       "33333333-3333-3333-3333-333333333333",
		CurrentPoint: domaintrip.Point{Latitude: 59.9, Longitude: 30.3},
		RecordedAt:   recordedAt,
	}
	if got != want {
		t.Errorf("toInput() = %#v, want %#v", got, want)
	}
}

func TestToProtoPreservesZeroRecordedAt(t *testing.T) {
	got, err := toProto(&domaintrip.Position{
		ID:         "42",
		RecordedAt: time.Time{},
	})
	if err != nil {
		t.Fatalf("toProto() error = %v", err)
	}
	if got.GetRecordedAt() == nil || !got.GetRecordedAt().AsTime().Equal(time.Time{}) {
		t.Errorf("recorded_at = %v, want zero time", got.GetRecordedAt())
	}
	if _, err := toProto(nil); err == nil {
		t.Fatal("toProto(nil) error = nil, want conversion error")
	}
}
