package finish

import (
	"fmt"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	domaintrip "github.com/NorseSway6/template.git/internal/domain/trip"
	tripv1 "github.com/NorseSway6/template.git/internal/generated/trip/v1"
)

// toProto преобразует структуру Trip в gRPC-ответ.
func toProto(t *domaintrip.Trip) (*tripv1.Trip, error) {
	if t == nil {
		return nil, fmt.Errorf("trip is nil")
	}

	statusValue, err := toProtoStatus(t.Status)
	if err != nil {
		return nil, err
	}

	result := &tripv1.Trip{
		Id:       t.ID,
		UserId:   t.UserID,
		DriverId: t.DriverID,
		StartPoint: &tripv1.Coordinates{
			Latitude:  t.StartPoint.Latitude,
			Longitude: t.StartPoint.Longitude,
		},
		EndPoint: &tripv1.Coordinates{
			Latitude:  t.EndPoint.Latitude,
			Longitude: t.EndPoint.Longitude,
		},
		Price:          t.Price,
		Status:         statusValue,
		StartedAt:      timestamppb.New(t.StartedAt),
		LastPositionAt: timestampOrNil(t.LastPositionAt),
	}
	if t.FinishedAt != nil {
		result.FinishedAt = timestamppb.New(*t.FinishedAt)
	}
	return result, nil
}

// toProtoStatus преобразует строковое представление статуса поездки в gRPC-тип TripStatus.
func toProtoStatus(status string) (tripv1.TripStatus, error) {
	switch status {
	case domaintrip.StatusActive:
		return tripv1.TripStatus_TRIP_STATUS_ACTIVE, nil
	case domaintrip.StatusCompleted:
		return tripv1.TripStatus_TRIP_STATUS_COMPLETED, nil
	default:
		return tripv1.TripStatus_TRIP_STATUS_UNSPECIFIED, fmt.Errorf("unknown trip status %q", status)
	}
}

// timestampOrNil возвращает указатель на timestamppb.Timestamp.
func timestampOrNil(value *time.Time) *timestamppb.Timestamp {
	if value == nil {
		return nil
	}
	return timestamppb.New(*value)
}
