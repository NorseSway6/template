package finish

import (
	"context"
	"log/slog"
	"time"

	"github.com/NorseSway6/template.git/internal/domain/trip"
)

// Usecase представляет бизнес-логику для завершения поездки.
type Usecase struct {
	repo    tripRepository
	tx      txManager
	metrics metrics
	events  eventPublisher
	streams positionStreamCloser
	logger  *slog.Logger
	now     func() time.Time
}

// New создает новый экземпляр Usecase.
func New(
	repo tripRepository,
	txManager txManager,
	now func() time.Time,
	metrics metrics,
	events eventPublisher,
	logger *slog.Logger,
	streams ...positionStreamCloser,
) *Usecase {
	var streamCloser positionStreamCloser
	if len(streams) > 0 {
		streamCloser = streams[0]
	}
	return &Usecase{
		repo: repo, tx: txManager, now: now, metrics: metrics,
		events: events, streams: streamCloser, logger: logger,
	}
}

// Do завершает поездку указанного tripID.
func (u *Usecase) Do(ctx context.Context, tripID string) (*trip.Trip, error) {
	var finishedTrip *trip.Trip

	err := u.tx.Do(ctx, func(ctx context.Context) error {
		t, err := u.repo.GetByID(ctx, tripID)
		if err != nil {
			return err
		}

		if err := t.Finish(u.now()); err != nil {
			return err
		}

		if err := u.repo.Save(ctx, t); err != nil {
			return err
		}

		finishedTrip = t
		return nil
	})

	if err == nil {
		if u.streams != nil {
			u.streams.CloseTrip(finishedTrip.ID)
		}
		u.metrics.TripCompleted(ctx)
		u.logger.InfoContext(ctx, "trip completed",
			"event", "trip.completed",
			"trip_id", finishedTrip.ID,
		)
		if err := u.events.PublishTripCompleted(ctx, finishedTrip); err != nil {
			u.metrics.EventPublished(ctx, "error")
			u.logger.ErrorContext(ctx, "publish trip completed event failed",
				"trip_id", finishedTrip.ID,
				"error", err,
			)
		} else {
			u.metrics.EventPublished(ctx, "success")
		}
	}

	return finishedTrip, err
}
