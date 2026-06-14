package config

import (
	"errors"
	"fmt"
	"os"
	"strings"
	"time"
)

type APIConfig struct {
	Port            string
	Brokers         []string
	Topic           string
	ShutdownTimeout time.Duration
	LogLevel        string
	LogFormat       string
}

func LoadConfig() (APIConfig, error) {
	cfg := APIConfig{
		Port:            getEnvOrDefault("PORT", "8080"),
		Topic:           getEnvOrDefault("KAFKA_TOPIC", "analytics_events"),
		ShutdownTimeout: 5 * time.Second,
		LogLevel:        getEnvOrDefault("LOG_LEVEL", "info"),
		LogFormat:       getEnvOrDefault("LOG_FORMAT", "json"),
	}

	for _, b := range strings.Split(getEnvOrDefault("KAFKA_BROKERS", "127.0.0.1:9094"), ",") {
		if t := strings.TrimSpace(b); t != "" {
			cfg.Brokers = append(cfg.Brokers, t)
		}
	}

	if v := os.Getenv("SHUTDOWN_TIMEOUT"); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil {
			return APIConfig{}, fmt.Errorf("Неверное значение SHUTDOWN_TIMEOUT %q: %w.", v, err)
		}
		cfg.ShutdownTimeout = d
	}

	return cfg, validateAPI(cfg)
}

func validateAPI(cfg APIConfig) error {
	if cfg.Port == "" {
		return errors.New("PORT не должен быть пустым.")
	}
	if len(cfg.Brokers) == 0 {
		return errors.New("KAFKA_BROKERS должен содержать хотя бы один адрес.")
	}
	if cfg.Topic == "" {
		return errors.New("KAFKA_TOPIC не должен быть пустым.")
	}
	return nil
}
