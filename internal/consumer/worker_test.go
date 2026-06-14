package consumer_test

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/segmentio/kafka-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"go-analytics/internal/consumer"
	"go-analytics/internal/delivery/http/dto"
	chstore "go-analytics/internal/store/clickhouse"
)

type seqFetcher struct {
	messages  []kafka.Message
	idx       int
	committed []kafka.Message
}

func (f *seqFetcher) FetchMessage(ctx context.Context) (kafka.Message, error) {
	select {
	case <-ctx.Done():
		return kafka.Message{}, ctx.Err()
	default:
	}

	if f.idx < len(f.messages) {
		msg := f.messages[f.idx]
		f.idx++
		return msg, nil
	}

	<-ctx.Done()
	return kafka.Message{}, ctx.Err()
}

func (f *seqFetcher) CommitMessages(_ context.Context, msgs ...kafka.Message) error {
	f.committed = append(f.committed, msgs...)
	return nil
}

type capturingRepo struct {
	batches [][]chstore.EventRow
	err     error
}

func (r *capturingRepo) InsertBatch(_ context.Context, rows []chstore.EventRow) error {
	if r.err != nil {
		return r.err
	}
	
	cp := make([]chstore.EventRow, len(rows))
	copy(cp, rows)
	r.batches = append(r.batches, cp)
	return nil
}

func newDiscardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func buildMessage(t *testing.T, eventID string) kafka.Message {
	t.Helper()
	pb := &dto.EnrichedEvent{
		EventId:    eventID,
		ProjectId:  "proj-test",
		EventType:  "page_view",
		UserId:     "user-1",
		Timestamp:  time.Now().UnixMilli(),
		ReceivedAt: time.Now().UnixMilli(),
		Properties: map[string]string{"url": "https://example.com"},
	}
	data, err := proto.Marshal(pb)
	require.NoError(t, err)
	return kafka.Message{Value: data}
}

func validUUID(t *testing.T) string {
	t.Helper()
	id, err := uuid.NewV7()
	require.NoError(t, err)
	return id.String()
}

func TestWorker_FlushOnSizeThreshold(t *testing.T) {
	const batchSize = 3

	msg1 := buildMessage(t, validUUID(t))
	msg2 := buildMessage(t, validUUID(t))
	msg3 := buildMessage(t, validUUID(t))

	fetcher := &seqFetcher{messages: []kafka.Message{msg1, msg2, msg3}}
	repo := &capturingRepo{}

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()

	w := consumer.NewWorker(newDiscardLogger(), fetcher, repo, consumer.WorkerConfig{
		BatchSize:    batchSize,
		BatchTimeout: 1 * time.Second,
	})
	err := w.Run(ctx)

	assert.NoError(t, err)
	require.Len(t, repo.batches, 1, "ожидаем ровно один InsertBatch")
	assert.Len(t, repo.batches[0], 3, "батч должен содержать все 3 события")
	assert.Len(t, fetcher.committed, 3, "все 3 offset'а должны быть закоммичены")
}

func TestWorker_FlushOnTimeout(t *testing.T) {
	msg1 := buildMessage(t, validUUID(t))

	fetcher := &seqFetcher{messages: []kafka.Message{msg1}}
	repo := &capturingRepo{}

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()

	w := consumer.NewWorker(newDiscardLogger(), fetcher, repo, consumer.WorkerConfig{
		BatchSize:    1000,
		BatchTimeout: 20 * time.Millisecond,
	})
	err := w.Run(ctx)

	assert.NoError(t, err)

	require.NotEmpty(t, repo.batches, "ожидаем flush по таймеру")

	allRows := 0
	for _, b := range repo.batches {
		allRows += len(b)
	}
	assert.Equal(t, 1, allRows, "в сумме должно быть вставлено 1 событие")
}

func TestWorker_SkipsBadMessage(t *testing.T) {
	badMsg := kafka.Message{Value: []byte("это не protobuf")}
	goodMsg := buildMessage(t, validUUID(t))

	fetcher := &seqFetcher{messages: []kafka.Message{badMsg, goodMsg}}
	repo := &capturingRepo{}

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()

	w := consumer.NewWorker(newDiscardLogger(), fetcher, repo, consumer.WorkerConfig{
		BatchSize:    1,
		BatchTimeout: 1 * time.Second,
	})
	err := w.Run(ctx)

	assert.NoError(t, err)
	require.Len(t, repo.batches, 1, "ожидаем один InsertBatch для хорошего сообщения")
	assert.Len(t, repo.batches[0], 1)
	assert.Len(t, fetcher.committed, 2, "оба offset должны быть закоммичены")
}

func TestWorker_DoesNotCommitOnInsertError(t *testing.T) {
	msg := buildMessage(t, validUUID(t))
	fetcher := &seqFetcher{messages: []kafka.Message{msg}}
	repo := &capturingRepo{err: assert.AnError}

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()

	w := consumer.NewWorker(newDiscardLogger(), fetcher, repo, consumer.WorkerConfig{
		BatchSize:    1,
		BatchTimeout: 1 * time.Second,
	})
	err := w.Run(ctx)

	assert.NoError(t, err, "worker должен завершиться без ошибки даже при сбоях ClickHouse")

	assert.Empty(t, fetcher.committed,
		"при ошибке InsertBatch offset НЕ должен коммититься (at-least-once)")
}

func TestWorker_FinalFlushOnShutdown(t *testing.T) {
	msg1 := buildMessage(t, validUUID(t))
	msg2 := buildMessage(t, validUUID(t))

	fetcher := &seqFetcher{messages: []kafka.Message{msg1, msg2}}
	repo := &capturingRepo{}

	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()

	w := consumer.NewWorker(newDiscardLogger(), fetcher, repo, consumer.WorkerConfig{
		BatchSize:    1000,
		BatchTimeout: 1 * time.Second,
	})
	err := w.Run(ctx)

	assert.NoError(t, err)

	totalInserted := 0
	for _, b := range repo.batches {
		totalInserted += len(b)
	}
	assert.Equal(t, 2, totalInserted, "оба события должны попасть в ClickHouse при shutdown")
}
