package config

import (
	"fmt"
	"os"
)

type Config struct {
	PostgresDSN string
	RedisAddr   string
	HTTPPort    string
	GRPCPort    string
	LogLevel    string
}

func Load() (*Config, error) {
	dsn := os.Getenv("POSTGRES_DSN")
	if dsn == "" {
		dsn = "postgres://dqms:dqms_secret@localhost:5432/dqms?sslmode=disable"
	}
	redisAddr := os.Getenv("REDIS_ADDR")
	if redisAddr == "" {
		redisAddr = "localhost:6379"
	}
	httpPort := os.Getenv("HTTP_PORT")
	if httpPort == "" {
		httpPort = "8083"
	}
	grpcPort := os.Getenv("GRPC_PORT")
	if grpcPort == "" {
		grpcPort = "9083"
	}
	return &Config{
		PostgresDSN: dsn,
		RedisAddr:   redisAddr,
		HTTPPort:    fmt.Sprintf(":%s", httpPort),
		GRPCPort:    fmt.Sprintf(":%s", grpcPort),
		LogLevel:    os.Getenv("LOG_LEVEL"),
	}, nil
}
