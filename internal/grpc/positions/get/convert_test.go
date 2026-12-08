package get

import (
	"testing"
	"time"

	domaintrip "github.com/NorseSway6/template.git/internal/domain/trip"
)

func TestToProtoConvertsPositionsAndZeroRecordedAt(t *testing.T) {
	got, err := toProto([]*domaintrip.Position{{
		ID:         "42",
		TripID:     "33333333-3333-3333-3333-333333333333",
		CurPoint:   domaintrip.Point{Latitude: 59.9, Longitude: 30.3},
		RecordedAt: time.Time{},
	}})
	if err != nil {
		t.Fatalf("toProto() error = %v", err)
	}
	if len(got.GetPositions()) != 1 {
		t.Fatalf("positions count = %d, want 1", len(got.GetPositions()))
	}
	position := got.GetPositions()[0]
	if position.GetId() != 42 || position.GetTripId() != "33333333-3333-3333-3333-333333333333" {
		t.Errorf("position identity = %#v", position)
	}
	if position.GetRecordedAt() == nil || !position.GetRecordedAt().AsTime().Equal(time.Time{}) {
		t.Errorf("recorded_at = %v, want zero time", position.GetRecordedAt())
	}
}

func TestToProtoRejectsNilPosition(t *testing.T) {
	if _, err := toProto([]*domaintrip.Position{nil}); err == nil {
		t.Fatal("toProto() error = nil, want conversion error")
	}
}
