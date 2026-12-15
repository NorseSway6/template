package kafka

import (
	"context"
	"strings"
	"time"

	"github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

// newPublishDurationMetric создает новую метрику типа Float64Histogram для измерения длительности публикации сообщений в Kafka.
func newPublishDurationMetric() (metric.Float64Histogram, error) {
	return otel.Meter("tripgo/kafka").Float64Histogram(
		"tripgo.kafka.publish.duration",
		metric.WithUnit("s"),
	)
}

// recordPublishDuration записывает длительность публикации сообщения в Kafka в метрику.
func recordPublishDuration(
	histogram metric.Float64Histogram,
	ctx context.Context,
	duration time.Duration,
	topic, result string,
	extraAttributes ...attribute.KeyValue,
) {
	attributes := make([]attribute.KeyValue, 0, 2+len(extraAttributes))
	attributes = append(attributes,
		attribute.String("topic", topic),
		attribute.String("result", result),
	)
	attributes = append(attributes, extraAttributes...)
	histogram.Record(ctx, duration.Seconds(), metric.WithAttributes(attributes...))
}

// startPublishSpan начинает новый span для публикации сообщения в Kafka.
func startPublishSpan(ctx context.Context, topic string) (context.Context, trace.Span) {
	ctx, span := otel.Tracer("tripgo/kafka").Start(ctx, "publish", trace.WithSpanKind(trace.SpanKindProducer))
	span.SetAttributes(
		attribute.String("messaging.system", "kafka"),
		attribute.String("messaging.destination.name", topic),
		attribute.String("messaging.operation.type", "publish"),
	)
	return ctx, span
}

// injectTraceHeaders добавляет заголовки трассировки в Kafka headers.
func injectTraceHeaders(ctx context.Context, headers []kafka.Header) []kafka.Header {
	carrier := propagation.MapCarrier{}
	otel.GetTextMapPropagator().Inject(ctx, carrier)
	for key, value := range carrier {
		found := false
		for i := range headers {
			if strings.EqualFold(headers[i].Key, key) {
				headers[i].Value = []byte(value)
				found = true
				break
			}
		}
		if !found {
			headers = append(headers, kafka.Header{Key: key, Value: []byte(value)})
		}
	}
	return headers
}

// ExtractTraceContext извлекает контекст трассировки из заголовков Kafka.
func ExtractTraceContext(ctx context.Context, headers []kafka.Header) context.Context {
	carrier := propagation.MapCarrier{}
	for _, header := range headers {
		carrier[header.Key] = string(header.Value)
	}
	return otel.GetTextMapPropagator().Extract(ctx, carrier)
}

// endPublishSpan завершает span публикации сообщения в Kafka, записывая ошибку, если она произошла.
func endPublishSpan(span trace.Span, err error) {
	if err != nil {
		span.RecordError(err)
		span.SetStatus(otelcodes.Error, err.Error())
	}
	span.End()
}
