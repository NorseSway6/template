package create

import (
	"context"

	dtrip "github.com/NorseSway6/template.git/internal/domain/trip"
	tripv1 "github.com/NorseSway6/template.git/internal/generated/trip/v1"
	"github.com/NorseSway6/template.git/internal/grpc/domainerror"
)

const requiredFieldReason = "is required"

// Handler обрабатывает gRPC-запросы, связанные с созданием позиции.
type Handler struct {
	uc     usecase
	cancel queueCanceller
}

// New создает новый Handler.
func New(uc usecase, cancel queueCanceller) *Handler {
	return &Handler{uc: uc, cancel: cancel}
}

// AddPosition сохраняет координату поездки.
func (h *Handler) AddPosition(ctx context.Context, req *tripv1.AddPositionRequest) (*tripv1.Position, error) {
	if req == nil {
		err := &dtrip.ValidationError{Field: "request", Reason: requiredFieldReason}
		return nil, domainerror.WriteError(ctx, err)
	}
	if req.Coordinates == nil {
		err := &dtrip.ValidationError{Field: "coordinates", Reason: requiredFieldReason}
		return nil, domainerror.WriteError(ctx, err)
	}
	if req.RecordedAt == nil {
		err := &dtrip.ValidationError{Field: "recorded_at", Reason: requiredFieldReason}
		return nil, domainerror.WriteError(ctx, err)
	}
	if err := req.RecordedAt.CheckValid(); err != nil {
		validationErr := &dtrip.ValidationError{Field: "recorded_at", Reason: "is invalid"}
		return nil, domainerror.WriteError(ctx, validationErr)
	}

	p, err := h.uc.Do(ctx, toInput(req))
	if err != nil {
		return nil, domainerror.WriteError(ctx, err)
	}

	result, err := toProto(p)
	if err != nil {
		return nil, domainerror.WriteError(ctx, err)
	}
	h.cancel.Cancel(req.TripId)

	return result, nil
}
