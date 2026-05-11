package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/dqms/notification-service/internal/consumer"
	"github.com/dqms/notification-service/internal/provider"
	"github.com/dqms/notification-service/internal/repository"
	"github.com/dqms/notification-service/internal/template"
	"github.com/rs/zerolog"
	"github.com/rs/zerolog/log"
)

func main() {
	log.Logger = log.Output(zerolog.ConsoleWriter{Out: os.Stdout, TimeFormat: time.RFC3339})

	brokers := []string{getOrDefault("KAFKA_BROKER", "localhost:9092")}
	postgresDSN := getOrDefault("POSTGRES_DSN", "postgres://dqms:dqms_secret@127.0.0.1:5433/dqms?sslmode=disable")

	db, err := repository.NewPostgres(postgresDSN)
	if err != nil {
		log.Fatal().Err(err).Msg("postgres")
	}

	var smsProvider provider.SMSProvider
	switch getOrDefault("SMS_PROVIDER", "log") {
	case "africas_talking":
		smsProvider = provider.NewAfricasTalking(
			os.Getenv("AT_API_KEY"),
			os.Getenv("AT_USERNAME"),
			os.Getenv("AT_FROM"),
		)
	default:
		smsProvider = provider.NewLogProvider()
	}

	tmpl := template.New()
	tmpl.AddDefault("TOKEN_ISSUED", "SMS", "en", "Your queue token is {{.TokenNumber}}. Estimated wait: {{.EWT}} minutes.")
	tmpl.AddDefault("TOKEN_CALLED", "SMS", "en", "Token {{.TokenNumber}} — please proceed to {{.CounterName}}.")
	tmpl.AddDefault("TOKEN_NO_SHOW", "SMS", "en", "You missed your turn (token {{.TokenNumber}}). Please rejoin.")
	tmpl.AddDefault("TOKEN_ALMOST_READY", "SMS", "en", "You are 2nd in line. Please make your way now.")

	notifRepo := repository.NewNotificationRepository(db)
	c := consumer.New(brokers, "qms.tokens", "notification-service", smsProvider, tmpl, notifRepo)

	ctx, cancel := context.WithCancel(context.Background())
	go c.Run(ctx)

	log.Info().Str("provider", smsProvider.Name()).Msg("notification-service started")

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit
	cancel()
	log.Info().Msg("notification-service shutdown")
}

func getOrDefault(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
