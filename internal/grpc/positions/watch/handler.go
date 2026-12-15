package watch

import (
	"fmt"
	"strconv"

	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	domaintrip "github.com/NorseSway6/template.git/internal/domain/trip"
	tripv1 "github.com/NorseSway6/template.git/internal/generated/trip/v1"
	"github.com/NorseSway6/template.git/internal/grpc/domainerror"
	"github.com/NorseSway6/template.git/internal/positionstream"
)

// Handler представляет gRPC-сервис для подписки на позиции поездки.
type Handler struct {
	tripLookup tripLookup
	streams    positionSubscription
}

// New создает новый экземпляр Handler.
func New(lookup tripLookup, streams positionSubscription) *Handler {
	return &Handler{tripLookup: lookup, streams: streams}
}

// WatchTripPositions обрабатывает запрос на подписку на позиции поездки.
func (h *Handler) WatchTripPositions(req *tripv1.WatchTripPositionsRequest, stream grpc.ServerStreamingServer[tripv1.Position]) error {
	if req == nil {
		return domainerror.WriteError(stream.Context(), &domaintrip.ValidationError{
			Field:  "request",
			Reason: "is required",
		})
	}
	id, err := uuid.Parse(req.GetTripId())
	if err != nil || id == uuid.Nil {
		return domainerror.WriteError(stream.Context(), &domaintrip.ValidationError{
			Field:  "trip_id",
			Reason: "must be a non-zero UUID",
		})
	}

	subscription, err := h.streams.Subscribe(id.String())
	if err != nil {
		if err == positionstream.ErrClosed {
			return status.Error(codes.Unavailable, "position stream is shutting down")
		}
		return status.Error(codes.Internal, "could not subscribe to trip positions")
	}
	defer subscription.Close()

	t, err := h.tripLookup.Do(stream.Context(), id.String())
	if err != nil {
		return domainerror.WriteError(stream.Context(), err)
	}
	if t == nil {
		return domainerror.WriteError(stream.Context(), fmt.Errorf("trip lookup returned nil trip"))
	}
	if t.Status == domaintrip.StatusCompleted {
		return nil
	}

	senderDone := make(chan error, 1)
	go func() {
		for {
			select {
			case <-stream.Context().Done():
				senderDone <- stream.Context().Err()
				return
			case position, ok := <-subscription.Positions:
				if !ok {
					senderDone <- nil
					return
				}
				response, err := toProto(position)
				if err != nil {
					senderDone <- err
					return
				}
				if err := stream.Send(response); err != nil {
					senderDone <- err
					return
				}
			}
		}
	}()

	select {
	case <-stream.Context().Done():
		return stream.Context().Err()
	case <-subscription.Overflow:
		return status.Error(codes.ResourceExhausted, "trip position subscriber is too slow")
	case err := <-senderDone:
		return err
	}
}

// toProto преобразует доменную модель позиции в gRPC-модель.
func toProto(position *domaintrip.Position) (*tripv1.Position, error) {
	if position == nil {
		return nil, fmt.Errorf("position is nil")
	}
	id, err := strconv.ParseInt(position.ID, 10, 64)
	if err != nil {
		return nil, fmt.Errorf("parse position ID: %w", err)
	}
	return &tripv1.Position{
		Id:     id,
		TripId: position.TripID,
		Coordinates: &tripv1.Coordinates{
			Latitude:  position.CurPoint.Latitude,
			Longitude: position.CurPoint.Longitude,
		},
		RecordedAt: timestamppb.New(position.RecordedAt),
	}, nil
}
