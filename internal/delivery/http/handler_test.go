package http_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"google.golang.org/protobuf/encoding/protojson"

	deliveryhttp "go-analytics/internal/delivery/http"
	"go-analytics/internal/delivery/http/dto"
	"go-analytics/internal/delivery/http/mocks"
)

func newDiscardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func newValidBody(t *testing.T) *bytes.Buffer {
	t.Helper()

	req := &dto.EventRequest{
		ProjectId: "proj-1",
		EventType: "page_view",
		UserId:    "user-42",
		Timestamp: time.Now().UnixMilli(),
	}

	data, err := protojson.Marshal(req)
	if err != nil {
		t.Fatalf("newValidBody: protojson.Marshal failed: %v", err)
	}

	return bytes.NewBuffer(data)
}

func TestTrack_Success(t *testing.T) {
	producerMock := &mocks.EventProducer{}
	producerMock.On("Send", mock.Anything, "proj-1", mock.Anything).Return(nil)

	handler := deliveryhttp.NewEventHandler(newDiscardLogger(), producerMock)

	req := httptest.NewRequest(http.MethodPost, "/v1/track", newValidBody(t))
	w := httptest.NewRecorder()

	handler.Track(w, req)

	assert.Equal(t, http.StatusAccepted, w.Code)
	assert.Equal(t, "application/json", w.Header().Get("Content-Type"))

	var resp map[string]string
	assert.NoError(t, json.NewDecoder(w.Body).Decode(&resp))
	assert.NotEmpty(t, resp["event_id"], "event_id must be present in response")

	producerMock.AssertExpectations(t)
}

func TestTrack_InvalidJSON(t *testing.T) {
	producerMock := &mocks.EventProducer{}
	handler := deliveryhttp.NewEventHandler(newDiscardLogger(), producerMock)

	req := httptest.NewRequest(http.MethodPost, "/v1/track", bytes.NewBufferString(`{not valid json`))
	w := httptest.NewRecorder()

	handler.Track(w, req)

	assert.Equal(t, http.StatusBadRequest, w.Code)
	producerMock.AssertNotCalled(t, "Send")
}

func TestTrack_Validation(t *testing.T) {
	tests := []struct {
		name string
		body *dto.EventRequest
	}{
		{
			name: "missing project_id",
			body: &dto.EventRequest{
				EventType: "page_view",
				UserId:    "user-42",
				Timestamp: time.Now().UnixMilli(),
			},
		},
		{
			name: "missing event_type",
			body: &dto.EventRequest{
				ProjectId: "proj-1",
				UserId:    "user-42",
				Timestamp: time.Now().UnixMilli(),
			},
		},
		{
			name: "missing user_id",
			body: &dto.EventRequest{
				ProjectId: "proj-1",
				EventType: "page_view",
				Timestamp: time.Now().UnixMilli(),
			},
		},
		{
			name: "zero timestamp",
			body: &dto.EventRequest{
				ProjectId: "proj-1",
				EventType: "page_view",
				UserId:    "user-42",
				Timestamp: 0,
			},
		},
		{
			name: "negative timestamp",
			body: &dto.EventRequest{
				ProjectId: "proj-1",
				EventType: "page_view",
				UserId:    "user-42",
				Timestamp: -1,
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			producerMock := &mocks.EventProducer{}
			handler := deliveryhttp.NewEventHandler(newDiscardLogger(), producerMock)

			data, err := protojson.Marshal(tc.body)
			if err != nil {
				t.Fatalf("protojson.Marshal: %v", err)
			}

			req := httptest.NewRequest(http.MethodPost, "/v1/track", bytes.NewBuffer(data))
			w := httptest.NewRecorder()

			handler.Track(w, req)

			assert.Equal(t, http.StatusUnprocessableEntity, w.Code)
			producerMock.AssertNotCalled(t, "Send")
		})
	}
}

func TestTrack_ProducerError(t *testing.T) {
	producerMock := &mocks.EventProducer{}
	producerMock.On("Send", mock.Anything, mock.Anything, mock.Anything).
		Return(errors.New("kafka: leader not available"))

	handler := deliveryhttp.NewEventHandler(newDiscardLogger(), producerMock)

	req := httptest.NewRequest(http.MethodPost, "/v1/track", newValidBody(t))
	w := httptest.NewRecorder()

	handler.Track(w, req)

	assert.Equal(t, http.StatusInternalServerError, w.Code)
	producerMock.AssertExpectations(t)
}

func TestTrack_OversizedBody(t *testing.T) {
	producerMock := &mocks.EventProducer{}
	handler := deliveryhttp.NewEventHandler(newDiscardLogger(), producerMock)

	oversized := bytes.Repeat([]byte("x"), 2<<20)
	req := httptest.NewRequest(http.MethodPost, "/v1/track", bytes.NewBuffer(oversized))
	w := httptest.NewRecorder()

	handler.Track(w, req)

	assert.Equal(t, http.StatusBadRequest, w.Code)
	producerMock.AssertNotCalled(t, "Send")
}
