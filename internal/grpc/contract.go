package grpc

import (
	"context"

	"google.golang.org/grpc"

	tripv1 "github.com/NorseSway6/template.git/internal/generated/trip/v1"
)

type tripService interface {
	tripv1.TripServiceServer
}

type (
	createTripHandler interface {
		CreateTrip(context.Context, *tripv1.CreateTripRequest) (*tripv1.Trip, error)
	}

	getTripHandler interface {
		GetTrip(context.Context, *tripv1.GetTripRequest) (*tripv1.Trip, error)
	}

	finishTripHandler interface {
		FinishTrip(context.Context, *tripv1.FinishTripRequest) (*tripv1.Trip, error)
	}

	addPositionHandler interface {
		AddPosition(context.Context, *tripv1.AddPositionRequest) (*tripv1.Position, error)
	}

	listPositionsHandler interface {
		ListPositions(context.Context, *tripv1.ListPositionsRequest) (*tripv1.ListPositionsResponse, error)
	}

	watchTripPositionsHandler interface {
		WatchTripPositions(*tripv1.WatchTripPositionsRequest, grpc.ServerStreamingServer[tripv1.Position]) error
	}
)
