package grpc

import (
	"context"

	"google.golang.org/grpc"

	tripv1 "github.com/NorseSway6/template.git/internal/generated/trip/v1"
)

// tripServiceImpl представляет реализацию gRPC-сервиса для работы с поездками.
type tripServiceImpl struct {
	tripv1.UnimplementedTripServiceServer
	createTrip     createTripHandler
	getTrip        getTripHandler
	finishTrip     finishTripHandler
	addPosition    addPositionHandler
	listPositions  listPositionsHandler
	watchPositions watchTripPositionsHandler
}

// NewTripService создает новый экземпляр tripService с предоставленными обработчиками.
func NewTripService(
	createTrip createTripHandler,
	getTrip getTripHandler,
	finishTrip finishTripHandler,
	addPosition addPositionHandler,
	listPositions listPositionsHandler,
	watchPositions watchTripPositionsHandler,
) tripService {
	return &tripServiceImpl{
		createTrip:     createTrip,
		getTrip:        getTrip,
		finishTrip:     finishTrip,
		addPosition:    addPosition,
		listPositions:  listPositions,
		watchPositions: watchPositions,
	}
}

// CreateTrip обрабатывает запрос на создание новой поездки.
func (s *tripServiceImpl) CreateTrip(ctx context.Context, req *tripv1.CreateTripRequest) (*tripv1.Trip, error) {
	return s.createTrip.CreateTrip(ctx, req)
}

// GetTrip обрабатывает запрос на получение информации о поездке.
func (s *tripServiceImpl) GetTrip(ctx context.Context, req *tripv1.GetTripRequest) (*tripv1.Trip, error) {
	return s.getTrip.GetTrip(ctx, req)
}

// FinishTrip обрабатывает запрос на завершение поездки.
func (s *tripServiceImpl) FinishTrip(ctx context.Context, req *tripv1.FinishTripRequest) (*tripv1.Trip, error) {
	return s.finishTrip.FinishTrip(ctx, req)
}

// AddPosition обрабатывает запрос на добавление позиции для поездки.
func (s *tripServiceImpl) AddPosition(ctx context.Context, req *tripv1.AddPositionRequest) (*tripv1.Position, error) {
	return s.addPosition.AddPosition(ctx, req)
}

// ListPositions обрабатывает запрос на получение списка позиций для поездки.
func (s *tripServiceImpl) ListPositions(ctx context.Context, req *tripv1.ListPositionsRequest) (*tripv1.ListPositionsResponse, error) {
	return s.listPositions.ListPositions(ctx, req)
}

// WatchTripPositions передает подписчику новые координаты поездки.
func (s *tripServiceImpl) WatchTripPositions(
	req *tripv1.WatchTripPositionsRequest,
	stream grpc.ServerStreamingServer[tripv1.Position],
) error {
	return s.watchPositions.WatchTripPositions(req, stream)
}

var _ tripService = (*tripServiceImpl)(nil)
