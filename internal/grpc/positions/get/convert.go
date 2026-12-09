package get

import (
	"fmt"
	"strconv"

	"google.golang.org/protobuf/types/known/timestamppb"

	domaintrip "github.com/NorseSway6/template.git/internal/domain/trip"
	tripv1 "github.com/NorseSway6/template.git/internal/generated/trip/v1"
)

// toProto преобразует структуру Position в gRPC-ответ.
func toProto(p []*domaintrip.Position) (*tripv1.ListPositionsResponse, error) {
	positions := make([]*tripv1.Position, 0, len(p))
	for _, pos := range p {
		if pos == nil {
			return nil, fmt.Errorf("position is nil")
		}
		id, err := strconv.ParseInt(pos.ID, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("parse position id: %w", err)
		}

		positions = append(positions, &tripv1.Position{
			Id:     id,
			TripId: pos.TripID,
			Coordinates: &tripv1.Coordinates{
				Latitude:  pos.CurPoint.Latitude,
				Longitude: pos.CurPoint.Longitude,
			},
			RecordedAt: timestamppb.New(pos.RecordedAt),
		})
	}

	result := &tripv1.ListPositionsResponse{
		Positions: positions,
	}

	return result, nil
}
