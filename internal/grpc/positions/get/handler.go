package get

import (
	"context"

	"github.com/google/uuid"

	dtrip "github.com/NorseSway6/template.git/internal/domain/trip"
	tripv1 "github.com/NorseSway6/template.git/internal/generated/trip/v1"
	"github.com/NorseSway6/template.git/internal/grpc/domainerror"
)

// Handler обрабатывает gRPC-запросы для получения маршрута поездки.
type Handler struct {
	uc usecase
}

// New создает новый Handler.
func New(uc usecase) *Handler {
	return &Handler{uc: uc}
}

// ListPositions возвращает маршрут поездки.
func (h *Handler) ListPositions(ctx context.Context, req *tripv1.ListPositionsRequest) (*tripv1.ListPositionsResponse, error) {
	if req == nil {
		err := &dtrip.ValidationError{Field: "request", Reason: "is required"}
		return nil, domainerror.WriteError(ctx, err)
	}
	id, err := uuid.Parse(req.GetTripId())
	if err != nil || id == uuid.Nil {
		validationErr := &dtrip.ValidationError{Field: "trip_id", Reason: "must be a non-zero UUID"}
		return nil, domainerror.WriteError(ctx, validationErr)
	}

	p, err := h.uc.Do(ctx, id.String())
	if err != nil {
		return nil, domainerror.WriteError(ctx, err)
	}

	result, err := toProto(p)
	if err != nil {
		return nil, domainerror.WriteError(ctx, err)
	}
	return result, nil
}
