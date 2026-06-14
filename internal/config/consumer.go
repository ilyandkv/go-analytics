package config

import (
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

type ConsumerConfig struct {
	Brokers  []string
	Topic    string
	GroupID  string
	MinBytes int
	MaxBytes int
	MaxWait  time.Duration

	ClickHouseAddr     string
	ClickHouseDatabase string
	ClickHouseUser     string
	ClickHousePassword string

	BatchSize    int
	BatchTimeout time.Duration

	MetricsPort     string
	ShutdownTimeout time.Duration
	LogLevel        string
	LogFormat       string
}

func LoadConsumerConfig() (ConsumerConfig, error) {
	cfg := ConsumerConfig{
		Topic:              getEnvOrDefault("KAFKA_TOPIC", "analytics_events"),
		GroupID:            getEnvOrDefault("KAFKA_GROUP_ID", "analytics_workers"),
		MinBytes:           10 * 1024,
		MaxBytes:           10 * 1024 * 1024,
		MaxWait:            500 * time.Millisecond,
		ClickHouseDatabase: getEnvOrDefault("CLICKHOUSE_DATABASE", "analytics"),
		ClickHouseUser:     getEnvOrDefault("CLICKHOUSE_USER", "default"),
		ClickHousePassword: getEnvOrDefault("CLICKHOUSE_PASSWORD", "default"),
		BatchSize:          5000,
		BatchTimeout:       5 * time.Second,
		MetricsPort:        getEnvOrDefault("METRICS_PORT", "9091"),
		ShutdownTimeout:    30 * time.Second,
		LogLevel:           getEnvOrDefault("LOG_LEVEL", "info"),
		LogFormat:          getEnvOrDefault("LOG_FORMAT", "json"),
	}

	for _, b := range strings.Split(getEnvOrDefault("KAFKA_BROKERS", "127.0.0.1:9094"), ",") {
		if t := strings.TrimSpace(b); t != "" {
			cfg.Brokers = append(cfg.Brokers, t)
		}
	}

	if addr := strings.TrimSpace(os.Getenv("CLICKHOUSE_ADDR")); addr != "" {
		cfg.ClickHouseAddr = addr
	} else {
		cfg.ClickHouseAddr = getEnvOrDefault("CLICKHOUSE_HOST", "127.0.0.1") + ":" +
			getEnvOrDefault("CLICKHOUSE_PORT", "9000")
	}

	if v := os.Getenv("BATCH_SIZE"); v != "" {
		n, err := strconv.Atoi(strings.TrimSpace(v))
		if err != nil {
			return ConsumerConfig{}, fmt.Errorf("Неверное значение BATCH_SIZE %q: %w.", v, err)
		}
		cfg.BatchSize = n
	}

	if v := os.Getenv("BATCH_TIMEOUT"); v != "" {
		d, err := time.ParseDuration(strings.TrimSpace(v))
		if err != nil {
			return ConsumerConfig{}, fmt.Errorf("Неверное значение BATCH_TIMEOUT %q: %w.", v, err)
		}
		cfg.BatchTimeout = d
	}

	if v := os.Getenv("SHUTDOWN_TIMEOUT"); v != "" {
		d, err := time.ParseDuration(strings.TrimSpace(v))
		if err != nil {
			return ConsumerConfig{}, fmt.Errorf("Неверное значение SHUTDOWN_TIMEOUT %q: %w.", v, err)
		}
		cfg.ShutdownTimeout = d
	}

	return cfg, validateConsumer(cfg)
}

func validateConsumer(cfg ConsumerConfig) error {
	var errs []string
	if len(cfg.Brokers) == 0 {
		errs = append(errs, "KAFKA_BROKERS должен содержать хотя бы один адрес.")
	}
	if cfg.Topic == "" {
		errs = append(errs, "KAFKA_TOPIC не должен быть пустым.")
	}
	if cfg.GroupID == "" {
		errs = append(errs, "KAFKA_GROUP_ID не должен быть пустым.")
	}
	if cfg.ClickHouseAddr == "" {
		errs = append(errs, "Адрес ClickHouse не должен быть пустым.")
	}
	if cfg.BatchSize <= 0 {
		errs = append(errs, "BATCH_SIZE должен быть положительным целым числом.")
	}
	if cfg.BatchTimeout <= 0 {
		errs = append(errs, "BATCH_TIMEOUT должен быть положительной длительностью.")
	}
	if len(errs) > 0 {
		return errors.New(strings.Join(errs, "\n"))
	}
	return nil
}
