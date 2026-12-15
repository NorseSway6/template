package create

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"

	"github.com/NorseSway6/template.git/internal/domain/trip"
	"github.com/NorseSway6/template.git/internal/model"
)

// Usecase представляет бизнес-логику для создания поездки.
type Usecase struct {
	repo    tripRepository
	tx      txManager
	metrics metrics
	logger  *slog.Logger
	now     func() time.Time
	newID   func() string
}

// New создает новый экземпляр Usecase.
func New(repo tripRepository, txManager txManager, now func() time.Time, newID func() string, metrics metrics, logger *slog.Logger) *Usecase {
	return &Usecase{repo: repo, tx: txManager, now: now, newID: newID, metrics: metrics, logger: logger}
}

// Do создает новую поездку на основе входных данных.
func (u *Usecase) Do(ctx context.Context, in model.CreateTripInput) (*trip.Trip, error) {
	t, err := u.newTrip(in)
	if err != nil {
		return nil, err
	}

	err = u.tx.Do(ctx, func(ctx context.Context) error {
		return u.repo.Create(ctx, t)
	})
	if err != nil {
		return nil, err
	}

	u.recordCreated(ctx, t)
	return t, nil
}

// DoFromCommand создает новую поездку на основе входных данных и id.
func (u *Usecase) DoFromCommand(ctx context.Context, in model.CreateTripInput, commandID string) (*trip.Trip, bool, error) {
	parsedCommandID, err := uuid.Parse(commandID)
	if err != nil || parsedCommandID == uuid.Nil {
		return nil, false, fmt.Errorf("command_id must be a non-zero UUID")
	}

	t, err := u.newTrip(in)
	if err != nil {
		return nil, false, err
	}

	created := false
	err = u.tx.Do(ctx, func(ctx context.Context) error {
		var createErr error
		created, createErr = u.repo.CreateFromCommand(ctx, t, parsedCommandID.String())
		return createErr
	})
	if err != nil {
		return nil, false, err
	}
	if !created {
		return nil, true, nil
	}

	u.recordCreated(ctx, t)
	return t, false, nil
}

func (u *Usecase) newTrip(in model.CreateTripInput) (*trip.Trip, error) {
	return trip.New(u.newID(), in.UserID, in.DriverID, in.Price, in.StartPoint, in.EndPoint, u.now())
}

func (u *Usecase) recordCreated(ctx context.Context, t *trip.Trip) {
	u.metrics.TripCreated(ctx)
	u.logger.InfoContext(ctx, "trip created",
		"event", "trip.created",
		"trip_id", t.ID,
	)
}
