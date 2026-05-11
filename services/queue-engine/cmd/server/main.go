package main

import (
	"context"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/dqms/queue-engine/internal/config"
	grpcclient "github.com/dqms/queue-engine/internal/grpc"
	"github.com/dqms/queue-engine/internal/handler"
	"github.com/dqms/queue-engine/internal/kafka"
	"github.com/dqms/queue-engine/internal/noshow"
	"github.com/dqms/queue-engine/internal/repository"
	"github.com/dqms/queue-engine/internal/service"
	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/go-chi/cors"
	"github.com/redis/go-redis/v9"
	"github.com/rs/zerolog"
	"github.com/rs/zerolog/log"
)

func main() {
	log.Logger = log.Output(zerolog.ConsoleWriter{Out: os.Stdout, TimeFormat: time.RFC3339})

	cfg, _ := config.Load()

	db, err := repository.NewPostgres(cfg.PostgresDSN)
	if err != nil {
		log.Fatal().Err(err).Msg("postgres")
	}

	rdb := redis.NewClient(&redis.Options{
		Addr:     cfg.RedisAddr,
		Password: cfg.RedisPassword,
	})

	priorityClient, err := grpcclient.NewPriorityClient(cfg.PriorityEngineAddr)
	if err != nil {
		log.Warn().Err(err).Msg("priority engine connection failed — will use base scores")
	}

	producer := kafka.NewProducer(cfg.KafkaBrokers)
	defer producer.Close()

	tokenRepo := repository.NewTokenRepository(db)
	redisRepo := repository.NewRedisRepository(rdb)

	svc := service.New(tokenRepo, redisRepo, priorityClient, producer, cfg.BaseScore, cfg.NoShowGraceSecs)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	enforcer := noshow.New(rdb, svc)
	go enforcer.Run(ctx)

	queueH := handler.NewQueueHandler(svc)
	tokenH := handler.NewTokenHandler(svc)

	r := chi.NewRouter()
	r.Use(middleware.RequestID)
	r.Use(middleware.Logger)
	r.Use(middleware.Recoverer)
	r.Use(cors.AllowAll().Handler)

	r.Get("/v1/health", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(200) })
	r.Get("/v1/ready", func(w http.ResponseWriter, r *http.Request) {
		if err := db.Ping(r.Context()); err != nil {
			w.WriteHeader(503)
			return
		}
		w.WriteHeader(200)
	})

	r.Route("/v1/queues/{queueId}", func(r chi.Router) {
		r.Post("/join", queueH.Join)
		r.Post("/next", queueH.CallNext)
	})

	r.Route("/v1/tokens/{tokenId}", func(r chi.Router) {
		r.Get("/", tokenH.Get)
		r.Patch("/", tokenH.UpdateStatus)
		r.Delete("/", tokenH.Cancel)
	})

	srv := &http.Server{Addr: cfg.HTTPPort, Handler: r}
	go func() {
		log.Info().Str("port", cfg.HTTPPort).Msg("queue-engine starting")
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatal().Err(err).Msg("server error")
		}
	}()

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	cancel()
	shutCtx, shutCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer shutCancel()
	srv.Shutdown(shutCtx)
	log.Info().Msg("queue-engine shutdown complete")
}
