package clickhouse

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

type EventRow struct {
	Timestamp  time.Time
	ProjectID  string
	EventType  string
	UserID     string
	SessionID  string
	Platform   string
	EventID    uuid.UUID
	ReceivedAt time.Time
	Properties map[string]string
}

var (
	batchSizeHist = promauto.NewHistogram(prometheus.HistogramOpts{
		Name:    "clickhouse_batch_size",
		Help:    "Number of events per ClickHouse batch insert.",
		Buckets: []float64{100, 500, 1000, 2500, 5000, 10000, 25000},
	})

	batchDuration = promauto.NewHistogram(prometheus.HistogramOpts{
		Name:    "clickhouse_batch_insert_duration_seconds",
		Help:    "Duration of ClickHouse PrepareBatch + Append + Send.",
		Buckets: prometheus.DefBuckets,
	})

	insertErrorsTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "clickhouse_insert_errors_total",
		Help: "Total number of failed ClickHouse batch inserts.",
	})
)

type Repository interface {
	InsertBatch(ctx context.Context, rows []EventRow) error
}

type EventRepository struct {
	client *Client
}

func NewEventRepository(client *Client) *EventRepository {
	return &EventRepository{client: client}
}

func (r *EventRepository) InsertBatch(ctx context.Context, rows []EventRow) error {
	if len(rows) == 0 {
		return nil
	}

	start := time.Now()

	batch, err := r.client.conn.PrepareBatch(ctx, fmt.Sprintf(
		`INSERT INTO %s.events
		(
			timestamp,
			project_id,
			event_type,
			user_id,
			session_id,
			platform,
			event_id,
			received_at,
			properties
		)`,
		r.client.database,
	))
	if err != nil {
		insertErrorsTotal.Inc()
		return fmt.Errorf("ClickHouse: ошибка подготовки батча: %w.", err)
	}

	for _, row := range rows {
		if err := batch.Append(
			row.Timestamp,
			row.ProjectID,
			row.EventType,
			row.UserID,
			row.SessionID,
			row.Platform,
			row.EventID,
			row.ReceivedAt,
			row.Properties,
		); err != nil {
			insertErrorsTotal.Inc()
			return fmt.Errorf("ClickHouse: ошибка добавления строки %s: %w.", row.EventID, err)
		}
	}

	if err := batch.Send(); err != nil {
		insertErrorsTotal.Inc()
		return fmt.Errorf("ClickHouse: ошибка отправки батча: %w.", err)
	}

	batchSizeHist.Observe(float64(len(rows)))
	batchDuration.Observe(time.Since(start).Seconds())

	return nil
}
