package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/pprof"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"

	"go-analytics/internal/config"
	deliveryHTTP "go-analytics/internal/delivery/http"
	httpMiddleware "go-analytics/internal/delivery/http/middleware"
	"go-analytics/internal/logger"
	"go-analytics/internal/store/kafka"
	"go-analytics/internal/telemetry"
)

func main() {
	cfg, err := config.LoadConfig()
	if err != nil {
		fmt.Fprintf(os.Stderr, "Ошибка конфигурации: %v.\n", err)
		os.Exit(1)
	}

	log := logger.New(cfg.LogLevel, cfg.LogFormat)

	telShutdown, err := telemetry.Setup(context.Background(), "analytics-api", "dev")
	if err != nil {
		log.Error("Не удалось инициализировать телеметрию.", slog.Any("error", err))
		os.Exit(1)
	}
	defer func() { _ = telShutdown(context.Background()) }()

	producer := kafka.NewProducer(cfg.Brokers, cfg.Topic)
	eventHandler := deliveryHTTP.NewEventHandler(log, producer)
	healthHandler := deliveryHTTP.NewHealthHandler(map[string]deliveryHTTP.HealthChecker{
		"kafka": producer,
	})

	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/track", eventHandler.Track)
	mux.HandleFunc("GET /health", healthHandler.Live)
	mux.HandleFunc("GET /ready", healthHandler.Ready)
	mux.Handle("/metrics", promhttp.Handler())
	mux.HandleFunc("/debug/pprof/", pprof.Index)
	mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
	mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
	mux.HandleFunc("/debug/pprof/trace", pprof.Trace)

	handler := httpMiddleware.Chain(
		mux,
		httpMiddleware.Tracing,
		httpMiddleware.RequestID,
		httpMiddleware.RealIP,
		httpMiddleware.NewStructuredLogger(log),
		httpMiddleware.Metrics,
		httpMiddleware.NewRecoverer(log),
	)

	server := &http.Server{
		Addr:              ":" + cfg.Port,
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       120 * time.Second,
		ErrorLog:          slog.NewLogLogger(log.Handler(), slog.LevelError),
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	serverErrors := make(chan error, 1)

	go func() {
		log.Info("Запуск API сервера.", slog.String("addr", server.Addr))
		if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			serverErrors <- err
		}
	}()

	var startErr error
	select {
	case startErr = <-serverErrors:
		log.Error("Сервер не смог запуститься.", slog.Any("error", startErr))
	case <-ctx.Done():
		log.Info("Получен сигнал завершения работы.")
	}

	shutdown(log, server, producer, cfg.ShutdownTimeout)

	if startErr != nil {
		os.Exit(1)
	}
}

func shutdown(log *slog.Logger, server *http.Server, closer io.Closer, timeout time.Duration) {
	log.Info("Начало плавного завершения работы.")

	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	if err := server.Shutdown(ctx); err != nil {
		log.Error("Ошибка при остановке HTTP-сервера.", slog.Any("error", err))
	}

	closeDone := make(chan error, 1)
	go func() { closeDone <- closer.Close() }()

	select {
	case <-ctx.Done():
		log.Error("Превышено время ожидания остановки продюсера.")
	case err := <-closeDone:
		if err != nil {
			log.Error("Ошибка при закрытии продюсера.", slog.Any("error", err))
		}
	}

	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		log.Warn("Плавная остановка прервана по таймауту — принудительный выход.")
	} else {
		log.Info("Завершение работы выполнено.")
	}
}
