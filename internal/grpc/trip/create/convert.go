package create

import (
	"fmt"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/NorseSway6/template.git/internal/domain/trip"
	dtrip "github.com/NorseSway6/template.git/internal/domain/trip"
	tripv1 "github.com/NorseSway6/template.git/internal/generated/trip/v1"
	"github.com/NorseSway6/template.git/internal/model"
)

// toInput преобразует gRPC-запрос в структуру CreateTripInput.
func toInput(req *tripv1.CreateTripRequest) model.CreateTripInput {
	return model.CreateTripInput{
		UserID:     req.UserId,
		DriverID:   req.DriverId,
		StartPoint: trip.Point{Latitude: req.StartPoint.Latitude, Longitude: req.StartPoint.Longitude},
		EndPoint:   trip.Point{Latitude: req.EndPoint.Latitude, Longitude: req.EndPoint.Longitude},
		Price:      req.Price,
	}
}

// toProto преобразует структуру Trip в gRPC-ответ.
func toProto(t *dtrip.Trip) (*tripv1.Trip, error) {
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
	case dtrip.StatusActive:
		return tripv1.TripStatus_TRIP_STATUS_ACTIVE, nil
	case dtrip.StatusCompleted:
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
