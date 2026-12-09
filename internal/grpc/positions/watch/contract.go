package watch

import (
	"context"

	"github.com/NorseSway6/template.git/internal/domain/trip"
	"github.com/NorseSway6/template.git/internal/positionstream"
)

type tripLookup interface {
	Do(ctx context.Context, tripID string) (*trip.Trip, error)
}

type positionSubscription interface {
	Subscribe(tripID string) (*positionstream.Subscription, error)
}
