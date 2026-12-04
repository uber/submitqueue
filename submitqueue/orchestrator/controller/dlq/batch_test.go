// Copyright (c) 2025 Uber Technologies, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package dlq

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/uber/submitqueue/platform/consumer"
	sqmq "github.com/uber/submitqueue/submitqueue/core/messagequeue"
	"github.com/uber/submitqueue/submitqueue/core/topickey"
	"github.com/uber/submitqueue/submitqueue/entity"
	storagemock "github.com/uber/submitqueue/submitqueue/extension/storage/mock"
	orchstoragemock "github.com/uber/submitqueue/submitqueue/orchestrator/extension/storage/mock"
	"go.uber.org/mock/gomock"
	"go.uber.org/zap/zaptest"
)

func TestDLQBatchController_InterfaceAndAccessors(t *testing.T) {
	ctrl := gomock.NewController(t)
	store := orchstoragemock.NewMockStorage(ctrl)
	store.EXPECT().GetQueueBatchStateStore().Return(newQueueBatchStateStore(ctrl)).AnyTimes()

	storageFactory := orchstoragemock.NewMockFactory(ctrl)
	storageFactory.EXPECT().For(gomock.Any()).Return(store, nil).AnyTimes()

	c := NewDLQBatchController(zaptest.NewLogger(t).Sugar(), testScope(), storageFactory, consumer.TopicRegistry{}, TopicKey(topickey.TopicKeyLand), "orchestrator-land-dlq")

	assert.Equal(t, "submitqueue-land_dlq", c.Name())
	assert.Equal(t, consumer.TopicKey("submitqueue-land_dlq"), c.TopicKey())
	assert.Equal(t, "orchestrator-land-dlq", c.ConsumerGroup())
}

func TestDLQBatchController_Process_FailsAndFansOut(t *testing.T) {
	ctrl := gomock.NewController(t)

	batchStore := storagemock.NewMockBatchStore(ctrl)
	batch := entity.Batch{
		ID: "9", Queue: "q", Contains: []string{"1"},
		State: entity.BatchStateLanding, Version: 2,
	}
	batchStore.EXPECT().Get(gomock.Any(), "9").Return(batch, nil)
	batchStore.EXPECT().Update(gomock.Any(), batchWithState(batch, entity.BatchStateFailed), int32(2), int32(3)).Return(nil)

	requestStore := storagemock.NewMockRequestStore(ctrl)
	request := entity.Request{
		ID: "1", Queue: "q", Version: 1, State: entity.RequestStateProcessing,
	}
	requestStore.EXPECT().Get(gomock.Any(), "1").Return(request, nil)
	requestStore.EXPECT().Update(gomock.Any(), requestWithState(request, entity.RequestStateError), int32(1), int32(2)).Return(nil)

	registry := newTestLogRegistry(t, ctrl, 1, func(entity.RequestLog) error {
		return nil
	})

	store := orchstoragemock.NewMockStorage(ctrl)
	store.EXPECT().GetQueueBatchStateStore().Return(newQueueBatchStateStore(ctrl)).AnyTimes()
	store.EXPECT().GetBatchStore().Return(batchStore).AnyTimes()
	store.EXPECT().GetRequestStore().Return(requestStore).AnyTimes()

	storageFactory := orchstoragemock.NewMockFactory(ctrl)
	storageFactory.EXPECT().For(gomock.Any()).Return(store, nil).AnyTimes()

	c := NewDLQBatchController(zaptest.NewLogger(t).Sugar(), testScope(), storageFactory, registry, TopicKey(topickey.TopicKeyLand), "orchestrator-land-dlq")

	payload, err := sqmq.MarshalID(sqmq.TopicKeyLand, "9", "q")
	require.NoError(t, err)

	delivery := newMockDelivery(ctrl, payload)
	require.NoError(t, c.Process(context.Background(), delivery))
}

func TestDLQBatchController_Process_TenantPayloadQueueMismatchAcks(t *testing.T) {
	ctrl := gomock.NewController(t)
	store := orchstoragemock.NewMockStorage(ctrl)
	storageFactory := orchstoragemock.NewMockFactory(ctrl)
	storageFactory.EXPECT().For(gomock.Any()).Return(store, nil).AnyTimes()

	c := NewDLQBatchController(zaptest.NewLogger(t).Sugar(), testScope(), storageFactory, consumer.TopicRegistry{}, TopicKey(topickey.TopicKeyLand), "orchestrator-land-dlq")

	payload, err := sqmq.MarshalID(sqmq.TopicKeyLand, "9", "q")
	require.NoError(t, err)

	require.NoError(t, c.Process(context.Background(), newMockDeliveryWithTenant(ctrl, payload, "other-queue")))
}

func TestDLQBatchController_Process_MalformedPayloadFails(t *testing.T) {
	ctrl := gomock.NewController(t)

	store := orchstoragemock.NewMockStorage(ctrl)
	store.EXPECT().GetQueueBatchStateStore().Return(newQueueBatchStateStore(ctrl)).AnyTimes()
	storageFactory := orchstoragemock.NewMockFactory(ctrl)
	storageFactory.EXPECT().For(gomock.Any()).Return(store, nil).AnyTimes()

	c := NewDLQBatchController(zaptest.NewLogger(t).Sugar(), testScope(), storageFactory, consumer.TopicRegistry{}, TopicKey(topickey.TopicKeyLand), "orchestrator-land-dlq")

	delivery := newMockDelivery(ctrl, []byte("garbage"))
	err := c.Process(context.Background(), delivery)
	require.Error(t, err)
}

func TestDLQBatchController_Process_EmptyIDFails(t *testing.T) {
	ctrl := gomock.NewController(t)

	store := orchstoragemock.NewMockStorage(ctrl)
	store.EXPECT().GetQueueBatchStateStore().Return(newQueueBatchStateStore(ctrl)).AnyTimes()
	storageFactory := orchstoragemock.NewMockFactory(ctrl)
	storageFactory.EXPECT().For(gomock.Any()).Return(store, nil).AnyTimes()

	c := NewDLQBatchController(zaptest.NewLogger(t).Sugar(), testScope(), storageFactory, consumer.TopicRegistry{}, TopicKey(topickey.TopicKeyLand), "orchestrator-land-dlq")

	payload, err := sqmq.MarshalID(sqmq.TopicKeyLand, "", "q")
	require.NoError(t, err)

	delivery := newMockDelivery(ctrl, payload)
	err = c.Process(context.Background(), delivery)
	require.Error(t, err)
}
