package main

import (
	"context"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/dqms/websocket-gateway/internal/config"
	"github.com/dqms/websocket-gateway/internal/handler"
	"github.com/dqms/websocket-gateway/internal/hub"
	"github.com/dqms/websocket-gateway/internal/subscriber"
	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/redis/go-redis/v9"
	"github.com/rs/zerolog"
	"github.com/rs/zerolog/log"
)

func main() {
	log.Logger = log.Output(zerolog.ConsoleWriter{Out: os.Stdout, TimeFormat: time.RFC3339})
	cfg := config.Load()

	rdb := redis.NewClient(&redis.Options{
		Addr:     cfg.RedisAddr,
		Password: cfg.RedisPassword,
	})
	if err := rdb.Ping(context.Background()).Err(); err != nil {
		log.Fatal().Err(err).Msg("redis")
	}

	h := hub.New()
	sub := subscriber.New(rdb, h, cfg.QueueEngineAddr)
	wsHandler := handler.New(h, sub)

	r := chi.NewRouter()
	r.Use(middleware.RequestID)
	r.Use(middleware.Logger)
	r.Use(middleware.Recoverer)

	r.Get("/v1/health", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(200) })
	r.Get("/v1/ws/staff", wsHandler.Staff)
	r.Get("/v1/ws/customer", wsHandler.Customer)

	srv := &http.Server{Addr: cfg.HTTPPort, Handler: r}
	go func() {
		log.Info().Str("port", cfg.HTTPPort).Msg("websocket-gateway starting")
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatal().Err(err).Msg("server error")
		}
	}()

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	srv.Shutdown(ctx)
	log.Info().Msg("websocket-gateway shutdown complete")
}
