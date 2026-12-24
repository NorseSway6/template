package finish

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"go.uber.org/mock/gomock"

	"github.com/NorseSway6/template.git/internal/domain/trip"
	"github.com/NorseSway6/template.git/internal/infra/telemetry"
)

func TestUsecaseDo(t *testing.T) {
	t.Run("closes position stream using normalized trip ID", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		repo := NewMocktripRepository(ctrl)
		tx := NewMocktxManager(ctrl)
		metrics := NewMockmetrics(ctrl)
		events := NewMockeventPublisher(ctrl)
		streams := NewMockpositionStreamCloser(ctrl)
		now := time.Date(2024, 3, 4, 5, 6, 7, 0, time.UTC)
		canonicalID := "abcdefab-cdef-4abc-8def-abcdefabcdef"
		upperID := "ABCDEFAB-CDEF-4ABC-8DEF-ABCDEFABCDEF"
		activeTrip := &trip.Trip{ID: canonicalID, Status: trip.StatusActive}
		uc := New(
			repo, tx, func() time.Time { return now }, metrics, events,
			telemetry.NewJSONLogger(slog.LevelInfo, "test", io.Discard), streams,
		)

		tx.EXPECT().Do(gomock.Any(), gomock.Any()).DoAndReturn(
			func(ctx context.Context, fn func(context.Context) error) error { return fn(ctx) },
		)
		repo.EXPECT().GetByID(gomock.Any(), upperID).Return(activeTrip, nil)
		repo.EXPECT().Save(gomock.Any(), activeTrip).Return(nil)
		streams.EXPECT().CloseTrip(canonicalID)
		metrics.EXPECT().TripCompleted(gomock.Any())
		events.EXPECT().PublishTripCompleted(gomock.Any(), activeTrip).Return(nil)
		metrics.EXPECT().EventPublished(gomock.Any(), "success")

		if _, err := uc.Do(context.Background(), upperID); err != nil {
			t.Fatalf("Do() error = %v", err)
		}
	})

	t.Run("success", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		repo := NewMocktripRepository(ctrl)
		tx := NewMocktxManager(ctrl)
		metrics := NewMockmetrics(ctrl)
		events := NewMockeventPublisher(ctrl)
		var logs bytes.Buffer
		now := time.Date(2024, 3, 4, 5, 6, 7, 0, time.UTC)
		logger := telemetry.NewJSONLogger(slog.LevelInfo, "test", &logs)
		uc := New(repo, tx, func() time.Time { return now }, metrics, events, logger)

		activeTrip := &trip.Trip{
			ID:         "trip-123",
			UserID:     "user-1",
			DriverID:   "driver-1",
			Status:     trip.StatusActive,
			Price:      1500,
			StartPoint: trip.Point{Latitude: 1, Longitude: 2},
			EndPoint:   trip.Point{Latitude: 3, Longitude: 4},
			StartedAt:  time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC),
		}

		tx.EXPECT().Do(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, fn func(context.Context) error) error {
			return fn(ctx)
		})
		repo.EXPECT().GetByID(gomock.Any(), "trip-123").Return(activeTrip, nil)
		repo.EXPECT().Save(gomock.Any(), gomock.AssignableToTypeOf(&trip.Trip{})).DoAndReturn(func(_ context.Context, got *trip.Trip) error {
			if got.Status != trip.StatusCompleted {
				t.Fatalf("status = %q, want %q", got.Status, trip.StatusCompleted)
			}
			if got.FinishedAt == nil || !got.FinishedAt.Equal(now) {
				t.Fatalf("finished_at = %v, want %v", got.FinishedAt, now)
			}
			return nil
		})
		metrics.EXPECT().TripCompleted(gomock.Any())
		events.EXPECT().PublishTripCompleted(gomock.Any(), activeTrip).Return(nil)
		metrics.EXPECT().EventPublished(gomock.Any(), "success")

		finished, err := uc.Do(context.Background(), "trip-123")
		if err != nil {
			t.Fatalf("Do() returned error: %v", err)
		}
		if finished == nil || finished.ID != "trip-123" {
			t.Fatalf("finished trip = %#v, want trip-123", finished)
		}
		if !strings.Contains(logs.String(), `"event":"trip.completed"`) ||
			!strings.Contains(logs.String(), `"trip_id":"trip-123"`) ||
			strings.Contains(logs.String(), "user-1") || strings.Contains(logs.String(), "driver-1") {
			t.Errorf("business event log contains missing or sensitive fields: %s", logs.String())
		}
	})

	t.Run("driver busy error", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		repo := NewMocktripRepository(ctrl)
		tx := NewMocktxManager(ctrl)
		metrics := NewMockmetrics(ctrl)
		events := NewMockeventPublisher(ctrl)
		uc := New(repo, tx, time.Now, metrics, events, telemetry.NewJSONLogger(slog.LevelInfo, "test", io.Discard))

		tx.EXPECT().Do(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, fn func(context.Context) error) error {
			return fn(ctx)
		})
		repo.EXPECT().GetByID(gomock.Any(), "trip-123").Return(nil, trip.ErrDriverBusy)
		metrics.EXPECT().TripCompleted(gomock.Any()).Times(0)
		events.EXPECT().PublishTripCompleted(gomock.Any(), gomock.Any()).Times(0)

		_, err := uc.Do(context.Background(), "trip-123")
		if !errors.Is(err, trip.ErrDriverBusy) {
			t.Fatalf("Do() error = %v, want %v", err, trip.ErrDriverBusy)
		}
	})

	t.Run("already completed trip error", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		repo := NewMocktripRepository(ctrl)
		tx := NewMocktxManager(ctrl)
		metrics := NewMockmetrics(ctrl)
		events := NewMockeventPublisher(ctrl)
		uc := New(repo, tx, time.Now, metrics, events, telemetry.NewJSONLogger(slog.LevelInfo, "test", io.Discard))
		completedTrip := &trip.Trip{Status: trip.StatusCompleted}
		ctx := context.Background()

		tx.EXPECT().Do(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, fn func(context.Context) error) error {
			return fn(ctx)
		})
		repo.EXPECT().GetByID(gomock.Any(), "trip-456").Return(completedTrip, nil)
		metrics.EXPECT().TripCompleted(gomock.Any()).Times(0)
		events.EXPECT().PublishTripCompleted(gomock.Any(), gomock.Any()).Times(0)

		_, err := uc.Do(ctx, "trip-456")
		if !errors.Is(err, trip.ErrTripCompleted) {
			t.Fatalf("Do() error = %v, want %v", err, trip.ErrTripCompleted)
		}
	})

	t.Run("event publish failure does not fail completion", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		repo := NewMocktripRepository(ctrl)
		tx := NewMocktxManager(ctrl)
		metrics := NewMockmetrics(ctrl)
		events := NewMockeventPublisher(ctrl)
		var logs bytes.Buffer
		now := time.Date(2024, 3, 4, 5, 6, 7, 0, time.UTC)
		uc := New(repo, tx, func() time.Time { return now }, metrics, events,
			telemetry.NewJSONLogger(slog.LevelInfo, "test", &logs))
		activeTrip := &trip.Trip{ID: "trip-789", Status: trip.StatusActive}

		tx.EXPECT().Do(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, fn func(context.Context) error) error {
			return fn(ctx)
		})
		repo.EXPECT().GetByID(gomock.Any(), "trip-789").Return(activeTrip, nil)
		repo.EXPECT().Save(gomock.Any(), gomock.Any()).Return(nil)
		metrics.EXPECT().TripCompleted(gomock.Any())
		events.EXPECT().PublishTripCompleted(gomock.Any(), activeTrip).Return(errors.New("broker unavailable"))
		metrics.EXPECT().EventPublished(gomock.Any(), "error")

		finished, err := uc.Do(context.Background(), "trip-789")
		if err != nil {
			t.Fatalf("Do() error = %v, want nil after successful completion", err)
		}
		if finished == nil || finished.Status != trip.StatusCompleted {
			t.Fatalf("finished trip = %#v, want completed trip", finished)
		}
		if !strings.Contains(logs.String(), `"level":"ERROR"`) ||
			!strings.Contains(logs.String(), "publish trip completed event failed") {
			t.Errorf("publish failure was not logged at error level: %s", logs.String())
		}
	})
}
