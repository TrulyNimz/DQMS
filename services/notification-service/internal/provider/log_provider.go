package provider

import (
	"context"

	"github.com/rs/zerolog/log"
)

type LogProvider struct{}

func NewLogProvider() *LogProvider { return &LogProvider{} }

func (p *LogProvider) Send(ctx context.Context, msg SMSMessage) error {
	log.Info().Str("to", msg.To).Str("body", msg.Body).Str("provider", "log").Msg("SMS sent (dev mode)")
	return nil
}

func (p *LogProvider) Name() string { return "log" }

func (p *LogProvider) HealthCheck(ctx context.Context) error { return nil }
