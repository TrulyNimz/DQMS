package provider

import "context"

type SMSMessage struct {
	To       string
	Body     string
	TenantID string
	TraceID  string
}

type SMSProvider interface {
	Send(ctx context.Context, msg SMSMessage) error
	Name() string
	HealthCheck(ctx context.Context) error
}
