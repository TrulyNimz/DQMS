package config

import (
	"fmt"
	"os"
)

type Config struct {
	RedisAddr        string
	RedisPassword    string
	QueueEngineAddr  string
	HTTPPort         string
	JWTPublicKeyPath string
}

func Load() *Config {
	return &Config{
		RedisAddr:        getOrDefault("REDIS_ADDR", "127.0.0.1:6379"),
		RedisPassword:    os.Getenv("REDIS_PASSWORD"),
		QueueEngineAddr:  getOrDefault("QUEUE_ENGINE_ADDR", "http://127.0.0.1:8091"),
		HTTPPort:         fmt.Sprintf(":%s", getOrDefault("HTTP_PORT", "8092")),
		JWTPublicKeyPath: getOrDefault("JWT_PUBLIC_KEY_PATH", ".secrets/jwt_public.pem"),
	}
}

func getOrDefault(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
