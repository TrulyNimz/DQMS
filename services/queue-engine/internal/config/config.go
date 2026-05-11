package config

import (
	"fmt"
	"os"
)

type Config struct {
	PostgresDSN        string
	RedisAddr          string
	RedisPassword      string
	KafkaBrokers       []string
	PriorityEngineAddr string
	HTTPPort           string
	BaseScore          float64
	NoShowGraceSecs    int
}

func Load() (*Config, error) {
	dsn := os.Getenv("POSTGRES_DSN")
	if dsn == "" {
		dsn = "postgres://dqms:dqms_secret@127.0.0.1:5433/dqms?sslmode=disable"
	}
	kafkaBroker := getEnvOrDefault("KAFKA_BROKER", "localhost:9092")
	priorityAddr := getEnvOrDefault("PRIORITY_ENGINE_ADDR", "localhost:9083")
	port := getEnvOrDefault("HTTP_PORT", "8091")
	return &Config{
		PostgresDSN:        dsn,
		RedisAddr:          getEnvOrDefault("REDIS_ADDR", "127.0.0.1:6379"),
		RedisPassword:      os.Getenv("REDIS_PASSWORD"),
		KafkaBrokers:       []string{kafkaBroker},
		PriorityEngineAddr: priorityAddr,
		HTTPPort:           fmt.Sprintf(":%s", port),
		BaseScore:          100,
		NoShowGraceSecs:    180,
	}, nil
}

func getEnvOrDefault(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
