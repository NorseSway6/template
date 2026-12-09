package create

import (
	"fmt"
	"strconv"

	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/NorseSway6/template.git/internal/domain/trip"
	tripv1 "github.com/NorseSway6/template.git/internal/generated/trip/v1"
	"github.com/NorseSway6/template.git/internal/model"
)

// toInput преобразует gRPC-запрос в структуру CreatePositionInput.
func toInput(req *tripv1.AddPositionRequest) model.CreatePositionInput {
	return model.CreatePositionInput{
		TripID: req.TripId,
		CurrentPoint: trip.Point{
			Latitude:  req.Coordinates.Latitude,
			Longitude: req.Coordinates.Longitude,
		},
		RecordedAt: req.RecordedAt.AsTime(),
	}
}

// toProto преобразует структуру Position в gRPC-ответ.
func toProto(p *trip.Position) (*tripv1.Position, error) {
	if p == nil {
		return nil, fmt.Errorf("position is nil")
	}

	id, err := strconv.ParseInt(p.ID, 10, 64)
	if err != nil {
		return nil, fmt.Errorf("parse position id: %w", err)
	}

	return &tripv1.Position{
		Id:     id,
		TripId: p.TripID,
		Coordinates: &tripv1.Coordinates{
			Latitude:  p.CurPoint.Latitude,
			Longitude: p.CurPoint.Longitude,
		},
		RecordedAt: timestamppb.New(p.RecordedAt),
	}, nil
}
