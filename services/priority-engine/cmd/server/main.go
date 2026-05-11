package main

import (
	"context"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	priorityv1 "github.com/dqms/priority-engine/gen/priority/v1"
	"github.com/dqms/priority-engine/internal/cache"
	"github.com/dqms/priority-engine/internal/config"
	"github.com/dqms/priority-engine/internal/evaluator"
	grpchandler "github.com/dqms/priority-engine/internal/grpc"
	"github.com/dqms/priority-engine/internal/handler"
	"github.com/dqms/priority-engine/internal/repository"
	"github.com/dqms/priority-engine/internal/service"
	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/go-chi/cors"
	"github.com/redis/go-redis/v9"
	"github.com/rs/zerolog"
	"github.com/rs/zerolog/log"
	"google.golang.org/grpc"
)

func main() {
	log.Logger = log.Output(zerolog.ConsoleWriter{Out: os.Stdout, TimeFormat: time.RFC3339})

	cfg := config.Load()

	db, err := repository.NewPostgres(cfg.PostgresDSN)
	if err != nil {
		log.Fatal().Err(err).Msg("connecting to postgres")
	}

	rdb := redis.NewClient(&redis.Options{Addr: cfg.RedisAddr, Password: cfg.RedisPassword})
	if err := rdb.Ping(context.Background()).Err(); err != nil {
		log.Fatal().Err(err).Msg("connecting to redis")
	}

	repo := repository.NewRuleRepository(db)
	ev := evaluator.New()
	ruleCache := cache.New(rdb, repo.GetActiveForTenant, 60*time.Second)

	svc := service.New(ruleCache, ev)
	scoreHandler := grpchandler.NewScoreHandler(svc)
	ruleHandler := handler.NewRuleHandler(repo, ruleCache, ev, rdb)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go ruleCache.SubscribeReloads(ctx)

	// gRPC server
	grpcServer := grpc.NewServer()
	priorityv1.RegisterPriorityEngineServer(grpcServer, scoreHandler)
	grpcLis, err := net.Listen("tcp", cfg.GRPCPort)
	if err != nil {
		log.Fatal().Err(err).Msg("gRPC listen")
	}
	go func() {
		log.Info().Str("port", cfg.GRPCPort).Msg("gRPC server starting")
		if err := grpcServer.Serve(grpcLis); err != nil {
			log.Error().Err(err).Msg("gRPC server error")
		}
	}()

	// HTTP server
	r := chi.NewRouter()
	r.Use(middleware.RequestID)
	r.Use(middleware.Logger)
	r.Use(middleware.Recoverer)
	r.Use(cors.AllowAll().Handler)

	r.Get("/v1/health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	r.Route("/v1/rule-sets", func(r chi.Router) {
		r.Post("/", ruleHandler.Create)
		r.Get("/{id}", ruleHandler.Get)
		r.Put("/{id}", ruleHandler.Update)
		r.Post("/{id}/preview", ruleHandler.Preview)
		r.Post("/{id}/activate", ruleHandler.Activate)
		r.Get("/{id}/audit", ruleHandler.GetAudit)
	})

	srv := &http.Server{Addr: cfg.HTTPPort, Handler: r}
	go func() {
		log.Info().Str("port", cfg.HTTPPort).Msg("HTTP server starting")
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatal().Err(err).Msg("HTTP server error")
		}
	}()

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	cancel()
	grpcServer.GracefulStop()
	shutCtx, shutCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer shutCancel()
	srv.Shutdown(shutCtx)
	log.Info().Msg("priority-engine shutdown complete")
}
