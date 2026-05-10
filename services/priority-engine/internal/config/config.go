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

func Load() *Config {
	return &Config{
		PostgresDSN: getOrDefault("POSTGRES_DSN", "postgres://dqms:dqms_secret@localhost:5432/dqms?sslmode=disable"),
		RedisAddr:   getOrDefault("REDIS_ADDR", "localhost:6379"),
		HTTPPort:    fmt.Sprintf(":%s", getOrDefault("HTTP_PORT", "8083")),
		GRPCPort:    fmt.Sprintf(":%s", getOrDefault("GRPC_PORT", "9083")),
		LogLevel:    os.Getenv("LOG_LEVEL"),
	}
}

func getOrDefault(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
