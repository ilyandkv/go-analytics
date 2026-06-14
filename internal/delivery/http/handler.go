package http

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"go-analytics/internal/delivery/http/dto"
)

// 1 MB
const maxBodySize = 1 << 20

type EventProducer interface {
	Send(ctx context.Context, key string, value []byte) error
}

type EventHandler struct {
	log      *slog.Logger
	producer EventProducer
}

func NewEventHandler(logger *slog.Logger, p EventProducer) *EventHandler {
	return &EventHandler{
		log:      logger,
		producer: p,
	}
}

type trackResponse struct {
	EventID string `json:"event_id"`
}

func (h *EventHandler) Track(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, maxBodySize)

	body, err := io.ReadAll(r.Body)
	if err != nil {
		writeError(w, "Не удалось прочитать тело запроса.", http.StatusBadRequest)
		return
	}
	defer r.Body.Close()

	var req dto.EventRequest
	if err := protojson.Unmarshal(body, &req); err != nil {
		writeError(w, "Неверное тело запроса.", http.StatusBadRequest)
		return
	}

	if err := validateEventRequest(&req); err != nil {
		writeError(w, err.Error(), http.StatusUnprocessableEntity)
		return
	}

	id, err := uuid.NewV7()
	if err != nil {
		h.log.Error("Не удалось сгенерировать ID события.", slog.Any("error", err))
		writeError(w, "Внутренняя ошибка сервера.", http.StatusInternalServerError)
		return
	}

	enriched := &dto.EnrichedEvent{
		Timestamp:  req.Timestamp,
		ProjectId:  req.ProjectId,
		EventType:  req.EventType,
		UserId:     req.UserId,
		SessionId:  req.SessionId,
		Platform:   req.Platform,
		Properties: req.Properties,
		EventId:    id.String(),
		ReceivedAt: time.Now().UnixMilli(),
	}

	kafkaBytes, err := proto.Marshal(enriched)
	if err != nil {
		h.log.Error("Не удалось сериализовать событие.", slog.Any("error", err))
		writeError(w, "Не удалось сериализовать событие.", http.StatusInternalServerError)
		return
	}

	if err := h.producer.Send(r.Context(), enriched.ProjectId, kafkaBytes); err != nil {
		h.log.Error("Не удалось опубликовать событие.", slog.Any("error", err))
		writeError(w, "Не удалось опубликовать событие.", http.StatusInternalServerError)
		return
	}

	writeJSON(w, http.StatusAccepted, trackResponse{EventID: enriched.EventId})
}

func validateEventRequest(req *dto.EventRequest) error {
	if req.ProjectId == "" {
		return errors.New("Поле project_id обязательно для заполнения.")
	}
	if req.EventType == "" {
		return errors.New("Поле event_type обязательно для заполнения.")
	}
	if req.UserId == "" {
		return errors.New("Поле user_id обязательно для заполнения.")
	}
	if req.Timestamp <= 0 {
		return errors.New("Поле timestamp должно быть положительным значением в миллисекундах Unix.")
	}
	return nil
}
