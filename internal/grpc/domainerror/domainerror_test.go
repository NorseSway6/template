package domainerror

import (
	"errors"
	"testing"

	"google.golang.org/grpc/codes"

	domaintrip "github.com/NorseSway6/template.git/internal/domain/trip"
)

func TestProblemMapsDomainErrors(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want codes.Code
	}{
		{name: "validation", err: &domaintrip.ValidationError{Field: "trip_id", Reason: "invalid"}, want: codes.InvalidArgument},
		{name: "trip not found", err: domaintrip.ErrTripNotFound, want: codes.NotFound},
		{name: "trip completed", err: domaintrip.ErrTripCompleted, want: codes.FailedPrecondition},
		{name: "driver busy", err: domaintrip.ErrDriverBusy, want: codes.AlreadyExists},
		{name: "internal", err: errors.New("database details"), want: codes.Internal},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := Problem(test.err).Code(); got != test.want {
				t.Errorf("Problem(%v).Code() = %s, want %s", test.err, got, test.want)
			}
		})
	}
}
