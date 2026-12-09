package create

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"go.uber.org/mock/gomock"

	"github.com/NorseSway6/template.git/internal/domain/trip"
	"github.com/NorseSway6/template.git/internal/infra/telemetry"
	"github.com/NorseSway6/template.git/internal/model"
)

const testTripID = "33333333-3333-3333-3333-333333333333"

func TestUsecaseDo(t *testing.T) {
	t.Run("success", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		repo := NewMocktripRepository(ctrl)
		tx := NewMocktxManager(ctrl)
		metrics := NewMockmetrics(ctrl)
		var logs bytes.Buffer
		now := time.Date(2024, 1, 2, 3, 4, 5, 0, time.UTC)
		logger := telemetry.NewJSONLogger(slog.LevelInfo, "test", &logs)
		uc := New(repo, tx, func() time.Time { return now }, func() string { return testTripID }, metrics, logger)
		in := model.CreateTripInput{UserID: "11111111-1111-1111-1111-111111111111", DriverID: "22222222-2222-2222-2222-222222222222", Price: 1500, StartPoint: trip.Point{Latitude: 1, Longitude: 2}, EndPoint: trip.Point{Latitude: 3, Longitude: 4}}

		tx.EXPECT().Do(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, fn func(context.Context) error) error {
			return fn(ctx)
		})
		repo.EXPECT().Create(gomock.Any(), gomock.AssignableToTypeOf(&trip.Trip{})).DoAndReturn(func(_ context.Context, got *trip.Trip) error {
			if got.ID != testTripID {
				t.Fatalf("trip ID = %q, want %q", got.ID, testTripID)
			}
			if got.Status != trip.StatusActive {
				t.Fatalf("status = %q, want %q", got.Status, trip.StatusActive)
			}
			return nil
		})
		metrics.EXPECT().TripCreated(gomock.Any())

		got, err := uc.Do(context.Background(), in)
		if err != nil {
			t.Fatalf("Do() returned error: %v", err)
		}
		if got == nil {
			t.Fatal("Do() returned nil trip")
		}
		if got.Price != in.Price {
			t.Fatalf("price = %d, want %d", got.Price, in.Price)
		}
		if !strings.Contains(logs.String(), `"event":"trip.created"`) ||
			!strings.Contains(logs.String(), `"trip_id":"`+testTripID+`"`) ||
			strings.Contains(logs.String(), "11111111-1111-1111-1111-111111111111") ||
			strings.Contains(logs.String(), "22222222-2222-2222-2222-222222222222") {
			t.Errorf("business event log contains missing or sensitive fields: %s", logs.String())
		}
	})

	t.Run("driver busy error propagates", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		repo := NewMocktripRepository(ctrl)
		tx := NewMocktxManager(ctrl)
		metrics := NewMockmetrics(ctrl)
		uc := New(repo, tx, time.Now, func() string { return testTripID }, metrics, telemetry.NewJSONLogger(slog.LevelInfo, "test", io.Discard))
		in := model.CreateTripInput{UserID: "11111111-1111-1111-1111-111111111111", DriverID: "22222222-2222-2222-2222-222222222222", Price: 1500, StartPoint: trip.Point{Latitude: 1, Longitude: 2}, EndPoint: trip.Point{Latitude: 3, Longitude: 4}}

		tx.EXPECT().Do(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, fn func(context.Context) error) error {
			return fn(ctx)
		})
		repo.EXPECT().Create(gomock.Any(), gomock.Any()).Return(trip.ErrDriverBusy)
		metrics.EXPECT().TripCreated(gomock.Any()).Times(0)

		_, err := uc.Do(context.Background(), in)
		if err != trip.ErrDriverBusy {
			t.Fatalf("Do() error = %v, want %v", err, trip.ErrDriverBusy)
		}
	})
}

func TestUsecaseDoFromCommand(t *testing.T) {
	commandID := "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
	input := model.CreateTripInput{
		UserID:     "11111111-1111-4111-8111-111111111111",
		DriverID:   "22222222-2222-4222-8222-222222222222",
		Price:      1450,
		StartPoint: trip.Point{Latitude: 59.9, Longitude: 30.3},
		EndPoint:   trip.Point{Latitude: 59.8, Longitude: 30.4},
	}

	t.Run("created once", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		repo := NewMocktripRepository(ctrl)
		tx := NewMocktxManager(ctrl)
		metrics := NewMockmetrics(ctrl)
		uc := New(repo, tx, time.Now, func() string { return testTripID }, metrics,
			telemetry.NewJSONLogger(slog.LevelInfo, "test", io.Discard))

		tx.EXPECT().Do(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, fn func(context.Context) error) error {
			return fn(ctx)
		})
		repo.EXPECT().CreateFromCommand(gomock.Any(), gomock.Any(), commandID).DoAndReturn(
			func(_ context.Context, created *trip.Trip, gotCommandID string) (bool, error) {
				if gotCommandID != commandID || created.ID != testTripID || created.DriverID != input.DriverID {
					t.Fatalf("CreateFromCommand() got trip=%#v commandID=%q", created, gotCommandID)
				}
				return true, nil
			},
		)
		metrics.EXPECT().TripCreated(gomock.Any())

		created, duplicate, err := uc.DoFromCommand(context.Background(), input, commandID)
		if err != nil {
			t.Fatalf("DoFromCommand() error = %v", err)
		}
		if duplicate || created == nil || created.ID != testTripID {
			t.Fatalf("DoFromCommand() = (%#v, %v), want created trip and duplicate=false", created, duplicate)
		}
	})

	t.Run("duplicate does not create another trip", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		repo := NewMocktripRepository(ctrl)
		tx := NewMocktxManager(ctrl)
		metrics := NewMockmetrics(ctrl)
		uc := New(repo, tx, time.Now, func() string { return testTripID }, metrics,
			telemetry.NewJSONLogger(slog.LevelInfo, "test", io.Discard))

		tx.EXPECT().Do(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, fn func(context.Context) error) error {
			return fn(ctx)
		})
		repo.EXPECT().CreateFromCommand(gomock.Any(), gomock.Any(), commandID).Return(false, nil)
		metrics.EXPECT().TripCreated(gomock.Any()).Times(0)

		created, duplicate, err := uc.DoFromCommand(context.Background(), input, commandID)
		if err != nil {
			t.Fatalf("DoFromCommand() error = %v", err)
		}
		if !duplicate || created != nil {
			t.Fatalf("DoFromCommand() = (%#v, %v), want nil trip and duplicate=true", created, duplicate)
		}
	})

	t.Run("invalid command ID is rejected", func(t *testing.T) {
		uc := New(nil, nil, time.Now, func() string { return testTripID }, nil, nil)
		if _, _, err := uc.DoFromCommand(context.Background(), input, "not-a-uuid"); err == nil {
			t.Fatal("DoFromCommand() error = nil, want invalid command ID error")
		}
	})
}
