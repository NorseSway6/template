package get

import (
	"testing"
	"time"

	domaintrip "github.com/NorseSway6/template.git/internal/domain/trip"
	tripv1 "github.com/NorseSway6/template.git/internal/generated/trip/v1"
)

func TestToProtoPreservesNilAndZeroTimes(t *testing.T) {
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
	if got.FinishedAt != nil {
		t.Errorf("finished_at = %v, want nil", got.FinishedAt)
	}
	if got.LastPositionAt != nil {
		t.Errorf("last_position_at = %v, want nil", got.LastPositionAt)
	}
}

func TestToProtoRejectsNilTrip(t *testing.T) {
	if _, err := toProto(nil); err == nil {
		t.Fatal("toProto(nil) error = nil, want conversion error")
	}
}

func TestToProtoPreservesCompletedTimestamp(t *testing.T) {
	finishedAt := time.Time{}
	lastPositionAt := time.Date(2026, 12, 5, 10, 5, 0, 0, time.UTC)
	got, err := toProto(&domaintrip.Trip{
		Status:         domaintrip.StatusCompleted,
		FinishedAt:     &finishedAt,
		LastPositionAt: &lastPositionAt,
	})
	if err != nil {
		t.Fatalf("toProto() error = %v", err)
	}
	if got.Status != tripv1.TripStatus_TRIP_STATUS_COMPLETED {
		t.Errorf("status = %v, want completed", got.Status)
	}
	if got.FinishedAt == nil || !got.FinishedAt.AsTime().Equal(finishedAt) {
		t.Errorf("finished_at = %v, want zero time", got.FinishedAt)
	}
	if got.LastPositionAt == nil || !got.LastPositionAt.AsTime().Equal(lastPositionAt) {
		t.Errorf("last_position_at = %v, want %v", got.LastPositionAt, lastPositionAt)
	}
}
