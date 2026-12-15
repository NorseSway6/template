package create

import (
	"context"
	"time"

	"github.com/NorseSway6/template.git/internal/domain/trip"
	"github.com/NorseSway6/template.git/internal/model"
)

// Usecase представляет бизнес-логику для создания поездки.
type Usecase struct {
	repo    tripRepository
	tx      txManager
	metrics metrics
	effects positionEffects
	now     func() time.Time
}

// New создает новый экземпляр Usecase.
func New(repo tripRepository, txManager txManager, now func() time.Time, metrics metrics, effects positionEffects) *Usecase {
	return &Usecase{repo: repo, tx: txManager, now: now, metrics: metrics, effects: effects}
}

// Do сохраняет позицию на основе входных данных.
func (u *Usecase) Do(ctx context.Context, in model.CreatePositionInput) (*trip.Position, error) {
	p, err := trip.NewPosition(in.TripID, in.CurrentPoint, in.RecordedAt, u.now())
	if err != nil {
		return nil, err
	}

	err = u.tx.Do(ctx, func(ctx context.Context) error {
		t, err := u.repo.GetByID(ctx, p.TripID)
		if err != nil {
			return err
		}
		if err := t.CheckAcceptsPositions(); err != nil {
			return err
		}

		return u.repo.SavePosition(ctx, p)
	})
	if err != nil {
		return nil, err
	}

	u.metrics.PositionSaved(ctx)
	if u.effects != nil {
		u.effects.Cancel(p.TripID)
		u.effects.Publish(p)
	}
	return p, nil
}
