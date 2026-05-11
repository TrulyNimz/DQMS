package service_test

import (
	"testing"

	"github.com/dqms/queue-engine/internal/model"
	"github.com/dqms/queue-engine/internal/service"
)

func TestValidTransitions(t *testing.T) {
	cases := []struct {
		from  model.TokenStatus
		to    model.TokenStatus
		valid bool
	}{
		{model.StatusWaiting, model.StatusCalled, true},
		{model.StatusCalled, model.StatusServing, true},
		{model.StatusServing, model.StatusServed, true},
		{model.StatusCalled, model.StatusNoShow, true},
		{model.StatusWaiting, model.StatusCancelled, true},
		{model.StatusCalled, model.StatusCancelled, true},
		// invalid
		{model.StatusServed, model.StatusWaiting, false},
		{model.StatusServed, model.StatusCalled, false},
		{model.StatusNoShow, model.StatusServing, false},
		{model.StatusCancelled, model.StatusWaiting, false},
	}

	for _, tc := range cases {
		err := service.ValidateTransition(tc.from, tc.to)
		isValid := err == nil
		if isValid != tc.valid {
			t.Errorf("transition %s→%s: expected valid=%v got valid=%v (err=%v)",
				tc.from, tc.to, tc.valid, isValid, err)
		}
	}
}
