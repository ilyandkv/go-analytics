package mocks

import (
	"context"

	deliveryhttp "go-analytics/internal/delivery/http"

	"github.com/stretchr/testify/mock"
)

var _ deliveryhttp.EventProducer = (*EventProducer)(nil)

type EventProducer struct {
	mock.Mock
}

func (m *EventProducer) Send(ctx context.Context, key string, value []byte) error {
	return m.Called(ctx, key, value).Error(0)
}
