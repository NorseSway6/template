package tripcommands

import (
	"context"

	"github.com/segmentio/kafka-go"

	"github.com/NorseSway6/template.git/internal/domain/trip"
	"github.com/NorseSway6/template.git/internal/model"
)

type createTripUsecase interface {
	DoFromCommand(ctx context.Context, input model.CreateTripInput, commandID string) (*trip.Trip, bool, error)
}

type reader interface {
	FetchMessage(ctx context.Context) (kafka.Message, error)
	CommitMessages(ctx context.Context, messages ...kafka.Message) error
	GroupLag(ctx context.Context) (int64, error)
	Close() error
}

type deadLetterPublisher interface {
	Publish(ctx context.Context, original kafka.Message, reason string, cause error) error
	Close() error
}

type metrics interface {
	Consumed(ctx context.Context, result string)
	Lag(ctx context.Context, lag int64)
	OffsetCommitFailed(ctx context.Context, stage string)
}
