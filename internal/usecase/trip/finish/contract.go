package finish

import (
	"context"

	"github.com/NorseSway6/template.git/internal/domain/trip"
)

//go:generate go tool mockgen -source=contract.go -destination=mocks_test.go -package=finish

type (
	tripRepository interface {
		GetByID(ctx context.Context, tripID string) (*trip.Trip, error)
		Save(ctx context.Context, t *trip.Trip) error
	}

	txManager interface {
		Do(ctx context.Context, fn func(ctx context.Context) error) error
	}

	metrics interface {
		TripCompleted(ctx context.Context)
		EventPublished(ctx context.Context, result string)
	}

	eventPublisher interface {
		PublishTripCompleted(ctx context.Context, finishedTrip *trip.Trip) error
	}

	positionStreamCloser interface {
		CloseTrip(tripID string)
	}
)
