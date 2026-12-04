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
	"github.com/uber-go/tally"
	"github.com/uber/submitqueue/platform/consumer"
	stovepipemq "github.com/uber/submitqueue/stovepipe/core/messagequeue"
	"github.com/uber/submitqueue/stovepipe/core/requestlog"
	requestlogmock "github.com/uber/submitqueue/stovepipe/core/requestlog/mock"
	"github.com/uber/submitqueue/stovepipe/entity"
	"github.com/uber/submitqueue/stovepipe/extension/storage"
	storagemock "github.com/uber/submitqueue/stovepipe/extension/storage/mock"
	"go.uber.org/mock/gomock"
	"go.uber.org/zap"
)

const testBuildID = "go-code-on-odin-submitqueue/builds/2867068"

type buildSignalDLQMocks struct {
	reqStore     *storagemock.MockRequestStore
	queueStore   *storagemock.MockQueueStore
	buildStore   *storagemock.MockBuildStore
	store        *storagemock.MockStorage
	materializer *requestlogmock.MockMaterializer
	metricsScope tally.TestScope
	history      *storagemock.MockRequestLogStore
	retainedLogs map[string]entity.RequestLog
}

func newBuildSignalController(t *testing.T, ctrl *gomock.Controller) (consumer.Controller, buildSignalDLQMocks) {
	t.Helper()

	scope := tally.NewTestScope("test", nil)
	m := buildSignalDLQMocks{
		reqStore:     storagemock.NewMockRequestStore(ctrl),
		queueStore:   storagemock.NewMockQueueStore(ctrl),
		buildStore:   storagemock.NewMockBuildStore(ctrl),
		store:        storagemock.NewMockStorage(ctrl),
		materializer: requestlogmock.NewMockMaterializer(ctrl),
		metricsScope: scope,
	}

	m.store.EXPECT().GetRequestStore().Return(m.reqStore).AnyTimes()
	m.store.EXPECT().GetQueueStore().Return(m.queueStore).AnyTimes()
	m.store.EXPECT().GetBuildStore().Return(m.buildStore).AnyTimes()

	m.history = storagemock.NewMockRequestLogStore(ctrl)
	m.retainedLogs = map[string]entity.RequestLog{}
	m.store.EXPECT().GetRequestLogStore().Return(m.history).AnyTimes()
	m.history.EXPECT().Get(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, _ string, id string) (entity.RequestLog, error) {
		if log, ok := m.retainedLogs[id]; ok {
			return log, nil
		}
		return entity.RequestLog{}, storage.ErrNotFound
	}).AnyTimes()

	storeFactory := storagemock.NewMockFactory(gomock.NewController(t))
	storeFactory.EXPECT().For(gomock.Any()).Return(m.store, nil).AnyTimes()

	c := NewDLQBuildSignalController(
		zap.NewNop().Sugar(),
		scope,
		storeFactory,
		m.materializer,
		TopicKey(stovepipemq.TopicKeyBuildSignal),
		"stovepipe-buildsignal-dlq",
	)
	return c, m
}

func buildSignalPayload(t *testing.T, id string) []byte {
	t.Helper()
	b, err := stovepipemq.Marshal(&stovepipemq.BuildSignal{Id: id, QueueName: testQueue})
	require.NoError(t, err)
	return b
}

func build() entity.Build {
	return entity.Build{
		ID:        testBuildID,
		RequestID: testID,
		Status:    entity.BuildStatusRunning,
		Version:   3,
	}
}

func TestBuildSignalProcess(t *testing.T) {
	tests := []struct {
		name       string
		payload    []byte
		tenant     string
		setup      func(m buildSignalDLQMocks)
		wantErr    bool
		wantMetric string
	}{
		{
			// The case this reconciler exists for: a poll message that
			// dead-lettered while its request was holding a build slot.
			name: "processing request releases the queue slot before marking failed",
			setup: func(m buildSignalDLQMocks) {
				m.buildStore.EXPECT().Get(gomock.Any(), testBuildID).Return(build(), nil)
				m.reqStore.EXPECT().Get(gomock.Any(), testID).Return(requestWithState(entity.RequestStateProcessing), nil)
				m.queueStore.EXPECT().Get(gomock.Any(), testQueue).Return(entity.Queue{
					Name: testQueue, InFlightCount: 1, Version: 5,
				}, nil)
				m.queueStore.EXPECT().Update(gomock.Any(), entity.Queue{
					Name: testQueue, InFlightCount: 0, Version: 5,
				}, int32(5), int32(6)).Return(nil)
				updated := requestWithState(entity.RequestStateProcessing)
				updated.State = entity.RequestStateFailed
				updated.OutcomeReason = entity.RequestOutcomeReasonBuildPollingExhausted
				updateCall := m.reqStore.EXPECT().Update(gomock.Any(), updated, int32(2), int32(3)).Return(nil)
				request := requestWithState(entity.RequestStateFailed)
				request.Version = 3
				m.materializer.EXPECT().PersistLog(
					gomock.Any(),
					m.store,
					requestlog.NewRequestStateLog(request, entity.RequestOutcomeReasonBuildPollingExhausted),
				).Return(nil).After(updateCall)
			},
		},
		{
			name: "already terminal request is a no-op",
			setup: func(m buildSignalDLQMocks) {
				m.buildStore.EXPECT().Get(gomock.Any(), testBuildID).Return(build(), nil)
				request := requestWithState(entity.RequestStateSucceeded)
				request.TerminalBuildID = testBuildID
				m.reqStore.EXPECT().Get(gomock.Any(), testID).Return(request, nil)
			},
		},
		{
			name: "build not found is a no-op",
			setup: func(m buildSignalDLQMocks) {
				m.buildStore.EXPECT().Get(gomock.Any(), testBuildID).Return(entity.Build{}, storage.ErrNotFound)
			},
		},
		{
			name: "build store error is returned",
			setup: func(m buildSignalDLQMocks) {
				m.buildStore.EXPECT().Get(gomock.Any(), testBuildID).Return(entity.Build{}, assert.AnError)
			},
			wantErr: true,
		},
		{
			name: "build without a request id is a no-op",
			setup: func(m buildSignalDLQMocks) {
				b := build()
				b.RequestID = ""
				m.buildStore.EXPECT().Get(gomock.Any(), testBuildID).Return(b, nil)
			},
		},
		{
			name: "slot release failure aborts the terminal write",
			setup: func(m buildSignalDLQMocks) {
				m.buildStore.EXPECT().Get(gomock.Any(), testBuildID).Return(build(), nil)
				m.reqStore.EXPECT().Get(gomock.Any(), testID).Return(requestWithState(entity.RequestStateProcessing), nil)
				m.queueStore.EXPECT().Get(gomock.Any(), testQueue).Return(entity.Queue{}, assert.AnError)
			},
			wantErr: true,
		},
		{
			name:    "malformed payload is returned as an error",
			payload: []byte("not-a-proto"),
			setup:   func(buildSignalDLQMocks) {},
			wantErr: true,
		},
		{
			name:       "empty build id is returned as an error",
			payload:    buildSignalPayload(t, ""),
			setup:      func(buildSignalDLQMocks) {},
			wantErr:    true,
			wantMetric: "test.buildsignal_dlq_controller.buildsignal_dlq.empty_id_errors+queue=monorepo/main",
		},
		{
			name:       "payload queue mismatch is acked",
			tenant:     "monorepo/release",
			setup:      func(buildSignalDLQMocks) {},
			wantErr:    false,
			wantMetric: "test.buildsignal_dlq_controller.buildsignal_dlq.queue_identity_errors+queue=monorepo/main",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			c, m := newBuildSignalController(t, ctrl)
			tt.setup(m)

			payload := tt.payload
			if payload == nil {
				payload = buildSignalPayload(t, testBuildID)
			}

			err := c.Process(queueContext(), delivery(t, ctrl, payload, tt.tenant))
			if tt.wantMetric != "" {
				counter, ok := m.metricsScope.Snapshot().Counters()[tt.wantMetric]
				require.True(t, ok)
				assert.EqualValues(t, 1, counter.Value())
			}

			if tt.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
		})
	}
}

func TestBuildSignalTopicKey(t *testing.T) {
	c, _ := newBuildSignalController(t, gomock.NewController(t))

	assert.Equal(t, consumer.TopicKey("buildsignal_dlq"), TopicKey(stovepipemq.TopicKeyBuildSignal))
	assert.Equal(t, consumer.TopicKey("buildsignal_dlq"), c.TopicKey())
	assert.Equal(t, "buildsignal_dlq", c.Name())
	assert.Equal(t, "stovepipe-buildsignal-dlq", c.ConsumerGroup())
}

func TestBuildSignalRecoveryPreservesAnotherFailureReason(t *testing.T) {
	ctrl := gomock.NewController(t)
	c, m := newBuildSignalController(t, ctrl)
	request := requestWithState(entity.RequestStateFailed)
	retained := requestlog.NewRequestStateLog(request, entity.RequestOutcomeReasonProcessingFailed)
	retained.TimestampMs = 1
	m.retainedLogs[retained.ID] = retained
	m.buildStore.EXPECT().Get(gomock.Any(), testBuildID).Return(build(), nil)
	m.reqStore.EXPECT().Get(gomock.Any(), testID).Return(request, nil)
	m.materializer.EXPECT().PersistLog(gomock.Any(), m.store, retained).Return(nil)
	require.NoError(t, c.Process(queueContext(), delivery(t, ctrl, buildSignalPayload(t, testBuildID), "")))
}
