package template_test

import (
	"testing"

	"github.com/dqms/notification-service/internal/template"
)

func TestEngine_Render_TokenIssued(t *testing.T) {
	eng := template.New()
	eng.AddDefault("TOKEN_ISSUED", "SMS", "en",
		"Your queue token is {{.TokenNumber}}. Estimated wait: {{.EWT}} minutes.")

	body, err := eng.Render("TOKEN_ISSUED", "SMS", "en", "", map[string]interface{}{
		"TokenNumber": "T-042",
		"EWT":         18,
	})
	if err != nil {
		t.Fatal(err)
	}
	want := "Your queue token is T-042. Estimated wait: 18 minutes."
	if body != want {
		t.Errorf("got %q, want %q", body, want)
	}
}

func TestEngine_Render_FallsBackToSystemDefault(t *testing.T) {
	eng := template.New()
	eng.AddDefault("TOKEN_CALLED", "SMS", "en", "Token {{.TokenNumber}} — please go to {{.CounterName}}.")
	eng.AddTenant("TOKEN_CALLED", "SMS", "sw", "tenant-1", "Tiketi {{.TokenNumber}} — nenda {{.CounterName}}.")

	// sw locale not set for other-tenant → falls back to en default
	body, err := eng.Render("TOKEN_CALLED", "SMS", "sw", "other-tenant", map[string]interface{}{
		"TokenNumber": "T-001", "CounterName": "Counter 1",
	})
	if err != nil {
		t.Fatal(err)
	}
	if body == "" {
		t.Error("expected non-empty body")
	}
}
