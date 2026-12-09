package get

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.uber.org/mock/gomock"

	domaintrip "github.com/NorseSway6/template.git/internal/domain/trip"
	api "github.com/NorseSway6/template.git/internal/generated"
)

func TestHandlerGetPositions(t *testing.T) {
	t.Parallel()

	tripID := uuid.MustParse("33333333-3333-3333-3333-333333333333")
	recordedAt := time.Date(2026, 12, 5, 10, 5, 0, 0, time.UTC)

	t.Run("success", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		uc := NewMockusecase(ctrl)
		uc.EXPECT().Do(gomock.Any(), tripID.String()).Return([]*domaintrip.Position{
			{
				ID: "42", TripID: tripID.String(),
				CurPoint:   domaintrip.Point{Latitude: 59.9, Longitude: 30.3},
				RecordedAt: recordedAt,
			},
		}, nil)

		req := httptest.NewRequest(http.MethodGet, "/api/v1/trips/"+tripID.String()+"/positions", nil)
		res := httptest.NewRecorder()
		New(uc).GetPosition(res, req, tripID)

		if res.Code != http.StatusOK {
			t.Fatalf("status = %d, want %d; body: %s", res.Code, http.StatusOK, res.Body.String())
		}
		var response api.TripPositionsResponse
		if err := json.Unmarshal(res.Body.Bytes(), &response); err != nil {
			t.Fatalf("decode response: %v", err)
		}
		if len(response.Positions) != 1 {
			t.Fatalf("positions count = %d, want 1", len(response.Positions))
		}
		position := response.Positions[0]
		if position.Id != 42 || position.TripId != tripID {
			t.Fatalf("position = %#v", position)
		}
		if position.Coordinates.Latitude != 59.9 || !position.RecordedAt.Equal(recordedAt) {
			t.Fatalf("position fields = %#v", position)
		}
	})

	t.Run("empty route", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		uc := NewMockusecase(ctrl)
		uc.EXPECT().Do(gomock.Any(), tripID.String()).Return(nil, nil)

		req := httptest.NewRequest(http.MethodGet, "/api/v1/trips/"+tripID.String()+"/positions", nil)
		res := httptest.NewRecorder()
		New(uc).GetPosition(res, req, tripID)

		if res.Code != http.StatusOK {
			t.Fatalf("status = %d, want %d; body: %s", res.Code, http.StatusOK, res.Body.String())
		}
		var response api.TripPositionsResponse
		if err := json.Unmarshal(res.Body.Bytes(), &response); err != nil {
			t.Fatalf("decode response: %v", err)
		}
		if response.Positions == nil || len(response.Positions) != 0 {
			t.Fatalf("positions = %#v, want empty array", response.Positions)
		}
	})

	t.Run("trip not found", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		uc := NewMockusecase(ctrl)
		uc.EXPECT().Do(gomock.Any(), tripID.String()).Return(nil, domaintrip.ErrTripNotFound)

		req := httptest.NewRequest(http.MethodGet, "/api/v1/trips/"+tripID.String()+"/positions", nil)
		res := httptest.NewRecorder()
		New(uc).GetPosition(res, req, tripID)

		if res.Code != http.StatusNotFound {
			t.Fatalf("status = %d, want %d", res.Code, http.StatusNotFound)
		}
		if !strings.Contains(res.Body.String(), `"code":"trip_not_found"`) {
			t.Fatalf("response body = %s", res.Body.String())
		}
	})

	t.Run("internal error details are hidden", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		uc := NewMockusecase(ctrl)
		uc.EXPECT().Do(gomock.Any(), tripID.String()).Return(nil, errors.New("database details"))

		req := httptest.NewRequest(http.MethodGet, "/api/v1/trips/"+tripID.String()+"/positions", nil)
		res := httptest.NewRecorder()
		New(uc).GetPosition(res, req, tripID)

		if res.Code != http.StatusInternalServerError {
			t.Fatalf("status = %d, want %d", res.Code, http.StatusInternalServerError)
		}
		if strings.Contains(res.Body.String(), "database details") {
			t.Fatalf("response exposes internal error: %s", res.Body.String())
		}
	})

	t.Run("invalid position id maps to internal error", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		uc := NewMockusecase(ctrl)
		uc.EXPECT().Do(gomock.Any(), tripID.String()).Return([]*domaintrip.Position{
			{ID: "not-an-int", TripID: tripID.String()},
		}, nil)

		req := httptest.NewRequest(http.MethodGet, "/api/v1/trips/"+tripID.String()+"/positions", nil)
		res := httptest.NewRecorder()
		New(uc).GetPosition(res, req, tripID)

		if res.Code != http.StatusInternalServerError {
			t.Fatalf("status = %d, want %d", res.Code, http.StatusInternalServerError)
		}
		if strings.Contains(res.Body.String(), "not-an-int") {
			t.Fatalf("response exposes invalid internal value: %s", res.Body.String())
		}
	})
}
