package finish

import (
	"testing"
	"time"

	domaintrip "github.com/NorseSway6/template.git/internal/domain/trip"
	tripv1 "github.com/NorseSway6/template.git/internal/generated/trip/v1"
)

func TestToProtoConvertsFinishedTripAndTimestamps(t *testing.T) {
	startedAt := time.Time{}
	finishedAt := time.Date(2026, 12, 5, 11, 0, 0, 0, time.UTC)
	got, err := toProto(&domaintrip.Trip{
		ID:         "33333333-3333-3333-3333-333333333333",
		Status:     domaintrip.StatusCompleted,
		StartedAt:  startedAt,
		FinishedAt: &finishedAt,
	})
	if err != nil {
		t.Fatalf("toProto() error = %v", err)
	}
	if got.Status != tripv1.TripStatus_TRIP_STATUS_COMPLETED {
		t.Errorf("status = %v, want completed", got.Status)
	}
	if got.StartedAt == nil || !got.StartedAt.AsTime().Equal(startedAt) {
		t.Errorf("started_at = %v, want zero time", got.StartedAt)
	}
	if got.FinishedAt == nil || !got.FinishedAt.AsTime().Equal(finishedAt) {
		t.Errorf("finished_at = %v, want %v", got.FinishedAt, finishedAt)
	}
}
