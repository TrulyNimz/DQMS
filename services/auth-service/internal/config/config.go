package config

import (
	"fmt"
	"os"
	"strconv"
)

type Config struct {
	Port              string
	PostgresURL       string
	RedisURL          string
	JWTPrivateKeyPath string
	JWTPublicKeyPath  string
	JWTAccessExpiry   int // seconds
	JWTRefreshExpiry  int // seconds
	Environment       string
}

func Load() (*Config, error) {
	cfg := &Config{
		Port:              getEnv("PORT", "8080"),
		PostgresURL:       mustEnv("POSTGRES_URL"),
		RedisURL:          mustEnv("REDIS_URL"),
		JWTPrivateKeyPath: getEnv("JWT_PRIVATE_KEY_PATH", ".secrets/jwt_private.pem"),
		JWTPublicKeyPath:  getEnv("JWT_PUBLIC_KEY_PATH", ".secrets/jwt_public.pem"),
		Environment:       getEnv("ENVIRONMENT", "development"),
	}

	var err error
	cfg.JWTAccessExpiry, err = strconv.Atoi(getEnv("JWT_ACCESS_EXPIRY", "3600"))
	if err != nil {
		return nil, fmt.Errorf("invalid JWT_ACCESS_EXPIRY: %w", err)
	}
	cfg.JWTRefreshExpiry, err = strconv.Atoi(getEnv("JWT_REFRESH_EXPIRY", "604800"))
	if err != nil {
		return nil, fmt.Errorf("invalid JWT_REFRESH_EXPIRY: %w", err)
	}

	return cfg, nil
}

func getEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func mustEnv(key string) string {
	v := os.Getenv(key)
	if v == "" {
		panic(fmt.Sprintf("required environment variable %q not set", key))
	}
	return v
}
