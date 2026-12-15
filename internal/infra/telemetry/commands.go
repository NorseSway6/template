package telemetry

import (
	"context"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// CommandMetrics содержит метрики, связанные с обработкой команд.
type CommandMetrics struct {
	consumed           metric.Int64Counter
	lag                metric.Int64Gauge
	offsetCommitErrors metric.Int64Counter
}

// NewCommandMetrics создает и возвращает новый экземпляр CommandMetrics с инициализированными метриками.
func NewCommandMetrics() (*CommandMetrics, error) {
	meter := otel.Meter("tripgo")
	consumed, err := meter.Int64Counter("tripgo.commands.consumed")
	if err != nil {
		return nil, err
	}
	lag, err := meter.Int64Gauge("tripgo.commands.consumer.lag")
	if err != nil {
		return nil, err
	}
	offsetCommitErrors, err := meter.Int64Counter("tripgo.commands.offset_commit.errors")
	if err != nil {
		return nil, err
	}
	return &CommandMetrics{
		consumed: consumed, lag: lag, offsetCommitErrors: offsetCommitErrors,
	}, nil
}

func (m *CommandMetrics) Consumed(ctx context.Context, result string) {
	m.consumed.Add(ctx, 1, metric.WithAttributes(attribute.String("result", result)))
}

func (m *CommandMetrics) Lag(ctx context.Context, lag int64) {
	m.lag.Record(ctx, lag)
}

func (m *CommandMetrics) OffsetCommitFailed(ctx context.Context, stage string) {
	m.offsetCommitErrors.Add(ctx, 1, metric.WithAttributes(attribute.String("stage", stage)))
}
