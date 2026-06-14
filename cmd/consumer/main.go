package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/pprof"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"

	"go-analytics/internal/config"
	"go-analytics/internal/consumer"
	"go-analytics/internal/logger"
	chstore "go-analytics/internal/store/clickhouse"
	kafkastore "go-analytics/internal/store/kafka"
	"go-analytics/internal/telemetry"
)

func main() {
	cfg, err := config.LoadConsumerConfig()
	if err != nil {
		fmt.Fprintf(os.Stderr, "Ошибка конфигурации: %v.\n", err)
		os.Exit(1)
	}

	log := logger.New(cfg.LogLevel, cfg.LogFormat)

	telShutdown, err := telemetry.Setup(context.Background(), "analytics-consumer", "dev")
	if err != nil {
		log.Error("Не удалось инициализировать телеметрию.", slog.Any("error", err))
		os.Exit(1)
	}
	defer func() { _ = telShutdown(context.Background()) }()

	log.Info("Запуск аналитического консьюмера.",
		slog.String("topic", cfg.Topic),
		slog.String("group_id", cfg.GroupID),
		slog.String("clickhouse", cfg.ClickHouseAddr),
		slog.Int("batch_size", cfg.BatchSize),
		slog.Duration("batch_timeout", cfg.BatchTimeout),
	)

	chClient, err := chstore.NewClient(chstore.Config{
		Addr:     cfg.ClickHouseAddr,
		Database: cfg.ClickHouseDatabase,
		User:     cfg.ClickHouseUser,
		Password: cfg.ClickHousePassword,
	})
	if err != nil {
		log.Error("Не удалось подключиться к ClickHouse.", slog.Any("error", err))
		os.Exit(1)
	}
	defer chClient.Close()

	migrateCtx, migrateCancel := context.WithTimeout(context.Background(), 30*time.Second)
	if err := chClient.Migrate(migrateCtx); err != nil {
		migrateCancel()
		log.Error("Ошибка миграции ClickHouse.", slog.Any("error", err))
		os.Exit(1)
	}
	migrateCancel()
	log.Info("Схема ClickHouse обновлена.")

	kafkaConsumer := kafkastore.NewConsumer(log, kafkastore.ConsumerConfig{
		Brokers:  cfg.Brokers,
		Topic:    cfg.Topic,
		GroupID:  cfg.GroupID,
		MinBytes: cfg.MinBytes,
		MaxBytes: cfg.MaxBytes,
		MaxWait:  cfg.MaxWait,
	})
	defer kafkaConsumer.Close()

	repo := chstore.NewEventRepository(chClient)
	w := consumer.NewWorker(log, kafkaConsumer, repo, consumer.WorkerConfig{
		BatchSize:    cfg.BatchSize,
		BatchTimeout: cfg.BatchTimeout,
	})

	metricsMux := http.NewServeMux()
	metricsMux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	})
	metricsMux.Handle("/metrics", promhttp.Handler())
	metricsMux.HandleFunc("/debug/pprof/", pprof.Index)
	metricsMux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
	metricsMux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	metricsMux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
	metricsMux.HandleFunc("/debug/pprof/trace", pprof.Trace)

	metricsServer := &http.Server{
		Addr:              ":" + cfg.MetricsPort,
		Handler:           metricsMux,
		ReadHeaderTimeout: 5 * time.Second,
		ErrorLog:          slog.NewLogLogger(log.Handler(), slog.LevelError),
	}

	go func() {
		log.Info("Сервер метрик прослушивает порт.", slog.String("port", cfg.MetricsPort))
		if err := metricsServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("Ошибка сервера метрик.", slog.Any("error", err))
		}
	}()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if err := w.Run(ctx); err != nil {
		log.Error("Воркер завершился с ошибкой.", slog.Any("error", err))
	}

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer shutdownCancel()
	if err := metricsServer.Shutdown(shutdownCtx); err != nil {
		log.Error("Ошибка при остановке сервера метрик.", slog.Any("error", err))
	}

	log.Info("Остановка консьюмера завершена.")
}
