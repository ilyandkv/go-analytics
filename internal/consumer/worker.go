package consumer

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"google.golang.org/protobuf/proto"

	"go-analytics/internal/delivery/http/dto"
	chstore "go-analytics/internal/store/clickhouse"
)

var (
	parseErrorsTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "consumer_parse_errors_total",
		Help: "Total number of Kafka messages that failed to deserialize.",
	})
)

type MessageFetcher interface {
	FetchMessage(ctx context.Context) (kafka.Message, error)
	CommitMessages(ctx context.Context, msgs ...kafka.Message) error
}

type WorkerConfig struct {
	BatchSize    int
	BatchTimeout time.Duration
}

type Worker struct {
	log     *slog.Logger
	fetcher MessageFetcher
	repo    chstore.Repository
	cfg     WorkerConfig
}

func NewWorker(logger *slog.Logger, fetcher MessageFetcher, repo chstore.Repository, cfg WorkerConfig) *Worker {
	return &Worker{
		log:     logger,
		fetcher: fetcher,
		repo:    repo,
		cfg:     cfg,
	}
}

func (w *Worker) Run(ctx context.Context) error {
	var msgBuf []kafka.Message
	var eventBuf []chstore.EventRow

	flush := func(flushCtx context.Context) {
		if len(eventBuf) == 0 {
			return
		}
		n := len(eventBuf)

		tracer := otel.Tracer("kafka-consumer")
		_, span := tracer.Start(flushCtx, "clickhouse.batch_insert")
		defer span.End()

		for {
			if err := w.repo.InsertBatch(flushCtx, eventBuf); err != nil {
				span.RecordError(err)
				span.SetStatus(codes.Error, err.Error())
				w.log.Error("Вставка в ClickHouse не удалась - оффсеты не подтверждены, будет повторная попытка.",
					slog.Any("error", err),
					slog.Int("batch_size", n),
				)
				select {
				case <-flushCtx.Done():
					return
				case <-time.After(5 * time.Second):
					continue
				}
			}
			break
		}

		if err := w.fetcher.CommitMessages(flushCtx, msgBuf...); err != nil {
			w.log.Warn("Не удалось подтвердить оффсеты Kafka после успешной вставки в ClickHouse.",
				slog.Any("error", err),
				slog.Int("batch_size", n),
			)
		}

		w.log.Info("Батч сброшен.", slog.Int("count", n))
		msgBuf = msgBuf[:0]
		eventBuf = eventBuf[:0]
	}

	for {
		fetchCtx, cancel := context.WithTimeout(ctx, w.cfg.BatchTimeout)
		msg, err := w.fetcher.FetchMessage(fetchCtx)
		cancel()

		if err != nil {
			if ctx.Err() != nil {
				shutdownCtx, shutdownCancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
				flush(shutdownCtx)
				shutdownCancel()
				return nil
			}

			if errors.Is(err, context.DeadlineExceeded) {
				flush(ctx)
				continue
			}

			w.log.Error("Не удалось получить сообщение.", slog.Any("error", err))
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(time.Second):
				continue
			}
		}

		row, err := toEventRow(ctx, msg)
		if err != nil {
			parseErrorsTotal.Inc()
			w.log.Warn("Пропуск повреждённого сообщения.",
				slog.Any("error", err),
				slog.Int64("offset", msg.Offset),
				slog.Int("partition", msg.Partition),
			)
			if cmErr := w.fetcher.CommitMessages(ctx, msg); cmErr != nil {
				w.log.Error("Не удалось подтвердить оффсет битого сообщения.", slog.Any("error", cmErr))
			}
			continue
		}

		msgBuf = append(msgBuf, msg)
		eventBuf = append(eventBuf, row)

		if len(eventBuf) >= w.cfg.BatchSize {
			flush(ctx)
		}
	}
}

func toEventRow(ctx context.Context, msg kafka.Message) (chstore.EventRow, error) {
	carrier := kafkaMsgHeaderCarrier(msg.Headers)
	parentCtx := otel.GetTextMapPropagator().Extract(ctx, carrier)

	tracer := otel.Tracer("kafka-consumer")
	_, span := tracer.Start(parentCtx, "kafka.consume")
	defer span.End()

	var pb dto.EnrichedEvent
	if err := proto.Unmarshal(msg.Value, &pb); err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
		return chstore.EventRow{}, fmt.Errorf("Ошибка десериализации proto: %w.", err)
	}

	eventID, err := uuid.Parse(pb.EventId)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
		return chstore.EventRow{}, fmt.Errorf("Неверный event_id %q: %w.", pb.EventId, err)
	}

	properties := pb.Properties
	if properties == nil {
		properties = make(map[string]string)
	}

	return chstore.EventRow{
		Timestamp:  time.UnixMilli(pb.Timestamp).UTC(),
		ProjectID:  pb.ProjectId,
		EventType:  pb.EventType,
		UserID:     pb.UserId,
		SessionID:  pb.SessionId,
		Platform:   pb.Platform,
		EventID:    eventID,
		ReceivedAt: time.UnixMilli(pb.ReceivedAt).UTC(),
		Properties: properties,
	}, nil
}

type kafkaMsgHeaderCarrier []kafka.Header

func (c kafkaMsgHeaderCarrier) Get(key string) string {
	for _, h := range c {
		if h.Key == key {
			return string(h.Value)
		}
	}
	return ""
}

func (c kafkaMsgHeaderCarrier) Set(_ string, _ string) {}
func (c kafkaMsgHeaderCarrier) Keys() []string {
	keys := make([]string, len(c))
	for i, h := range c {
		keys[i] = h.Key
	}
	return keys
}

var _ propagation.TextMapCarrier = kafkaMsgHeaderCarrier(nil)
