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

package merge

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/uber-go/tally"
	mergestrategypb "github.com/uber/submitqueue/api/base/mergestrategy/protopb"
	runwaymq "github.com/uber/submitqueue/api/runway/messagequeue"
	runwaypb "github.com/uber/submitqueue/api/runway/messagequeue/protopb"
	entityqueue "github.com/uber/submitqueue/platform/base/messagequeue"
	"github.com/uber/submitqueue/platform/consumer"
	consumermock "github.com/uber/submitqueue/platform/consumer/mock"
	queuemock "github.com/uber/submitqueue/platform/extension/messagequeue/mock"
	"github.com/uber/submitqueue/runway/extension/merger"
	mergermock "github.com/uber/submitqueue/runway/extension/merger/mock"
	"go.uber.org/mock/gomock"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest"
	"go.uber.org/zap/zaptest/observer"
)

const (
	testID           = "1"
	testQueue        = "test-queue"
	testPartitionKey = "test-queue"
)

func newDelivery(t *testing.T, ctrl *gomock.Controller, payload []byte) *consumermock.MockDelivery {
	t.Helper()
	msg := entityqueue.NewMessage(testID, payload, testPartitionKey, nil)
	msg.Tenant = testQueue
	d := consumermock.NewMockDelivery(ctrl)
	d.EXPECT().Message().Return(msg).AnyTimes()
	d.EXPECT().Attempt().Return(1).AnyTimes()
	return d
}

func requestPayload(t *testing.T, req *runwaymq.MergeRequest) []byte {
	t.Helper()
	payload, err := runwaymq.Marshal(req)
	require.NoError(t, err)
	return payload
}

func newRegistry(t *testing.T, ctrl *gomock.Controller, publishErr error) (consumer.TopicRegistry, *queuemock.MockPublisher) {
	t.Helper()
	pub := queuemock.NewMockPublisher(ctrl)
	pub.EXPECT().Publish(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, _ string, _ entityqueue.Message) error {
			return publishErr
		},
	).AnyTimes()

	q := queuemock.NewMockQueue(ctrl)
	q.EXPECT().Publisher().Return(pub).AnyTimes()

	registry, err := consumer.NewTopicRegistry([]consumer.TopicConfig{
		{Key: runwaymq.TopicKeyMergeSignal, Name: "merge-signal", Queue: q},
	})
	require.NoError(t, err)
	return registry, pub
}

func newController(t *testing.T, factory merger.Factory, registry consumer.TopicRegistry) *Controller {
	t.Helper()
	return NewController(Params{
		Logger:        zaptest.NewLogger(t).Sugar(),
		Scope:         tally.NoopScope,
		MergerFactory: factory,
		Registry:      registry,
		TopicKey:      runwaymq.TopicKeyMerge,
		ConsumerGroup: "runway-merge",
	})
}

func TestNewController(t *testing.T) {
	ctrl := gomock.NewController(t)
	factory := mergermock.NewMockFactory(ctrl)
	registry, _ := newRegistry(t, ctrl, nil)

	controller := newController(t, factory, registry)
	require.NotNil(t, controller)
	assert.Equal(t, runwaymq.TopicKeyMerge, controller.TopicKey())
	assert.Equal(t, "runway-merge", controller.ConsumerGroup())
	assert.Equal(t, "merge", controller.Name())
}

func TestProcess_Success(t *testing.T) {
	ctrl := gomock.NewController(t)

	expectedResult := &runwaymq.MergeResult{
		Id:      testID,
		Outcome: runwaypb.Outcome_SUCCEEDED,
		Steps: []*runwaymq.StepResult{
			{StepId: "step-1", Outputs: []*runwaymq.StepOutput{{Id: "abc123"}}},
		},
	}

	m := mergermock.NewMockMerger(ctrl)
	m.EXPECT().Merge(gomock.Any(), gomock.Any()).Return(expectedResult, nil)

	factory := mergermock.NewMockFactory(ctrl)
	factory.EXPECT().For(merger.Config{QueueName: testQueue}).Return(m, nil)

	var gotTopic string
	var gotPayload []byte
	var gotTenant string
	pub := queuemock.NewMockPublisher(ctrl)
	pub.EXPECT().Publish(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, topic string, msg entityqueue.Message) error {
			gotTopic = topic
			gotPayload = msg.Payload
			gotTenant = msg.Tenant
			return nil
		},
	)
	q := queuemock.NewMockQueue(ctrl)
	q.EXPECT().Publisher().Return(pub).AnyTimes()
	registry, err := consumer.NewTopicRegistry([]consumer.TopicConfig{
		{Key: runwaymq.TopicKeyMergeSignal, Name: "merge-signal", Queue: q},
	})
	require.NoError(t, err)

	controller := newController(t, factory, registry)

	req := &runwaymq.MergeRequest{
		Id:        testID,
		QueueName: testQueue,
		Steps:     []*runwaymq.MergeStep{{StepId: "step-1"}},
	}
	delivery := newDelivery(t, ctrl, requestPayload(t, req))

	require.NoError(t, controller.Process(context.Background(), delivery))

	assert.Equal(t, "merge-signal", gotTopic)
	assert.Equal(t, testQueue, gotTenant)
	result := &runwaymq.MergeResult{}
	require.NoError(t, runwaymq.Unmarshal(gotPayload, result))
	assert.Equal(t, testID, result.Id)
	assert.Equal(t, runwaypb.Outcome_SUCCEEDED, result.Outcome)
	require.Len(t, result.Steps, 1)
	require.Len(t, result.Steps[0].Outputs, 1)
	assert.Equal(t, "abc123", result.Steps[0].Outputs[0].Id)
}

func TestProcess_RejectsTenantPayloadQueueMismatch(t *testing.T) {
	ctrl := gomock.NewController(t)
	factory := mergermock.NewMockFactory(ctrl)
	registry, _ := newRegistry(t, ctrl, nil)
	controller := newController(t, factory, registry)
	request := &runwaymq.MergeRequest{Id: testID, QueueName: testQueue}
	msg := entityqueue.NewMessage(testID, requestPayload(t, request), testPartitionKey, nil)
	msg.Tenant = "other-queue"
	delivery := consumermock.NewMockDelivery(ctrl)
	delivery.EXPECT().Message().Return(msg).AnyTimes()

	require.Error(t, controller.Process(context.Background(), delivery))
}

func TestProcess_MergeConflict(t *testing.T) {
	ctrl := gomock.NewController(t)

	m := mergermock.NewMockMerger(ctrl)
	m.EXPECT().Merge(gomock.Any(), gomock.Any()).Return(nil, fmt.Errorf("conflict in foo.go: %w", merger.ErrConflict))

	factory := mergermock.NewMockFactory(ctrl)
	factory.EXPECT().For(merger.Config{QueueName: testQueue}).Return(m, nil)

	var gotTopic string
	var gotPayload []byte
	pub := queuemock.NewMockPublisher(ctrl)
	pub.EXPECT().Publish(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, topic string, msg entityqueue.Message) error {
			gotTopic = topic
			gotPayload = msg.Payload
			return nil
		},
	)
	q := queuemock.NewMockQueue(ctrl)
	q.EXPECT().Publisher().Return(pub).AnyTimes()
	registry, err := consumer.NewTopicRegistry([]consumer.TopicConfig{
		{Key: runwaymq.TopicKeyMergeSignal, Name: "merge-signal", Queue: q},
	})
	require.NoError(t, err)

	controller := newController(t, factory, registry)

	req := &runwaymq.MergeRequest{
		Id:        testID,
		QueueName: testQueue,
		Steps:     []*runwaymq.MergeStep{{StepId: "step-1"}},
	}
	delivery := newDelivery(t, ctrl, requestPayload(t, req))

	require.NoError(t, controller.Process(context.Background(), delivery))

	assert.Equal(t, "merge-signal", gotTopic)
	result := &runwaymq.MergeResult{}
	require.NoError(t, runwaymq.Unmarshal(gotPayload, result))
	assert.Equal(t, testID, result.Id)
	assert.Equal(t, runwaypb.Outcome_FAILED, result.Outcome)
	assert.NotEmpty(t, result.Reason)
}

func TestProcess_PartialLandIsReportedOnFailure(t *testing.T) {
	ctrl := gomock.NewController(t)

	partial := &runwaymq.MergeResult{
		Id:      testID,
		Outcome: runwaypb.Outcome_FAILED,
		Steps: []*runwaymq.StepResult{
			{StepId: "step-1", Outputs: []*runwaymq.StepOutput{{Id: "abc123"}}},
			{StepId: "step-2", Reason: "conflict"},
		},
	}
	m := mergermock.NewMockMerger(ctrl)
	m.EXPECT().Merge(gomock.Any(), gomock.Any()).Return(partial, fmt.Errorf("step-2: %w", merger.ErrConflict))

	factory := mergermock.NewMockFactory(ctrl)
	factory.EXPECT().For(merger.Config{QueueName: testQueue}).Return(m, nil)

	var gotPayload []byte
	pub := queuemock.NewMockPublisher(ctrl)
	pub.EXPECT().Publish(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, _ string, msg entityqueue.Message) error {
			gotPayload = msg.Payload
			return nil
		},
	)
	q := queuemock.NewMockQueue(ctrl)
	q.EXPECT().Publisher().Return(pub).AnyTimes()
	registry, err := consumer.NewTopicRegistry([]consumer.TopicConfig{
		{Key: runwaymq.TopicKeyMergeSignal, Name: "merge-signal", Queue: q},
	})
	require.NoError(t, err)

	controller := newController(t, factory, registry)

	req := &runwaymq.MergeRequest{
		Id:        testID,
		QueueName: testQueue,
		Steps:     []*runwaymq.MergeStep{{StepId: "step-1"}, {StepId: "step-2"}, {StepId: "step-3"}},
	}
	delivery := newDelivery(t, ctrl, requestPayload(t, req))

	require.NoError(t, controller.Process(context.Background(), delivery))

	result := &runwaymq.MergeResult{}
	require.NoError(t, runwaymq.Unmarshal(gotPayload, result))
	assert.Equal(t, runwaypb.Outcome_FAILED, result.Outcome)
	assert.NotEmpty(t, result.Reason)
	require.Len(t, result.Steps, 2)
	assert.Equal(t, "step-1", result.Steps[0].StepId)
	require.Len(t, result.Steps[0].Outputs, 1)
	assert.Equal(t, "abc123", result.Steps[0].Outputs[0].Id)
	assert.Equal(t, "step-2", result.Steps[1].StepId)
	assert.NotEmpty(t, result.Steps[1].Reason)
}

func TestProcess_InvalidRequest(t *testing.T) {
	ctrl := gomock.NewController(t)

	m := mergermock.NewMockMerger(ctrl)
	m.EXPECT().Merge(gomock.Any(), gomock.Any()).Return(nil, fmt.Errorf("bad strategy: %w", merger.ErrInvalidRequest))

	factory := mergermock.NewMockFactory(ctrl)
	factory.EXPECT().For(merger.Config{QueueName: testQueue}).Return(m, nil)

	var gotTopic string
	var gotPayload []byte
	pub := queuemock.NewMockPublisher(ctrl)
	pub.EXPECT().Publish(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, topic string, msg entityqueue.Message) error {
			gotTopic = topic
			gotPayload = msg.Payload
			return nil
		},
	)
	q := queuemock.NewMockQueue(ctrl)
	q.EXPECT().Publisher().Return(pub).AnyTimes()
	registry, err := consumer.NewTopicRegistry([]consumer.TopicConfig{
		{Key: runwaymq.TopicKeyMergeSignal, Name: "merge-signal", Queue: q},
	})
	require.NoError(t, err)

	controller := newController(t, factory, registry)

	req := &runwaymq.MergeRequest{
		Id:        testID,
		QueueName: testQueue,
		Steps:     []*runwaymq.MergeStep{{StepId: "step-1"}},
	}
	delivery := newDelivery(t, ctrl, requestPayload(t, req))

	require.NoError(t, controller.Process(context.Background(), delivery))

	assert.Equal(t, "merge-signal", gotTopic)
	result := &runwaymq.MergeResult{}
	require.NoError(t, runwaymq.Unmarshal(gotPayload, result))
	assert.Equal(t, testID, result.Id)
	assert.Equal(t, runwaypb.Outcome_FAILED, result.Outcome)
	assert.NotEmpty(t, result.Reason)
}

func TestProcess_MergerInfraError(t *testing.T) {
	ctrl := gomock.NewController(t)

	m := mergermock.NewMockMerger(ctrl)
	m.EXPECT().Merge(gomock.Any(), gomock.Any()).Return(nil, fmt.Errorf("git timeout"))

	factory := mergermock.NewMockFactory(ctrl)
	factory.EXPECT().For(merger.Config{QueueName: testQueue}).Return(m, nil)

	registry, _ := newRegistry(t, ctrl, nil)
	controller := newController(t, factory, registry)

	req := &runwaymq.MergeRequest{
		Id:        testID,
		QueueName: testQueue,
		Steps:     []*runwaymq.MergeStep{{StepId: "step-1"}},
	}
	delivery := newDelivery(t, ctrl, requestPayload(t, req))

	err := controller.Process(context.Background(), delivery)
	require.Error(t, err)
}

func TestProcess_FactoryError(t *testing.T) {
	ctrl := gomock.NewController(t)

	factory := mergermock.NewMockFactory(ctrl)
	factory.EXPECT().For(merger.Config{QueueName: testQueue}).Return(nil, fmt.Errorf("unknown queue"))

	registry, _ := newRegistry(t, ctrl, nil)
	controller := newController(t, factory, registry)

	req := &runwaymq.MergeRequest{
		Id:        testID,
		QueueName: testQueue,
		Steps:     []*runwaymq.MergeStep{{StepId: "step-1"}},
	}
	delivery := newDelivery(t, ctrl, requestPayload(t, req))

	err := controller.Process(context.Background(), delivery)
	require.Error(t, err)
}

func TestProcess_PublishError(t *testing.T) {
	ctrl := gomock.NewController(t)

	expectedResult := &runwaymq.MergeResult{
		Id:      testID,
		Outcome: runwaypb.Outcome_SUCCEEDED,
	}

	m := mergermock.NewMockMerger(ctrl)
	m.EXPECT().Merge(gomock.Any(), gomock.Any()).Return(expectedResult, nil)

	factory := mergermock.NewMockFactory(ctrl)
	factory.EXPECT().For(merger.Config{QueueName: testQueue}).Return(m, nil)

	registry, _ := newRegistry(t, ctrl, fmt.Errorf("publish failed"))
	controller := newController(t, factory, registry)

	req := &runwaymq.MergeRequest{
		Id:        testID,
		QueueName: testQueue,
		Steps:     []*runwaymq.MergeStep{{StepId: "step-1"}},
	}
	delivery := newDelivery(t, ctrl, requestPayload(t, req))

	err := controller.Process(context.Background(), delivery)
	require.Error(t, err)
}

func TestProcess_DeserializeError(t *testing.T) {
	ctrl := gomock.NewController(t)
	factory := mergermock.NewMockFactory(ctrl)
	registry, _ := newRegistry(t, ctrl, nil)
	controller := newController(t, factory, registry)

	delivery := newDelivery(t, ctrl, []byte(`{"id": not json}`))

	require.Error(t, controller.Process(context.Background(), delivery))
}

func TestProcess_LogsMergeOutcomeAtInfo(t *testing.T) {
	steps := []*runwaymq.MergeStep{
		{StepId: "step-1", Strategy: mergestrategypb.Strategy_SQUASH_REBASE},
		{StepId: "step-2", Strategy: mergestrategypb.Strategy_SQUASH_REBASE},
	}
	tests := []struct {
		name          string
		mergeResult   *runwaymq.MergeResult
		mergeErr      error
		publishErr    error
		wantErr       bool
		wantCompleted int
		wantLanded    []interface{}
		wantLandedMsg string
	}{
		{
			name: "success logs one line with identifying fields",
			mergeResult: &runwaymq.MergeResult{
				Id:      testID,
				Outcome: runwaypb.Outcome_SUCCEEDED,
				Steps: []*runwaymq.StepResult{
					{StepId: "step-1", Outputs: []*runwaymq.StepOutput{{Id: "abc123"}}},
					{StepId: "step-2", Outputs: []*runwaymq.StepOutput{{Id: "def456"}}},
				},
			},
			wantCompleted: 1,
		},
		{
			name: "success with publish failure still logs the completed line",
			mergeResult: &runwaymq.MergeResult{
				Id:      testID,
				Outcome: runwaypb.Outcome_SUCCEEDED,
				Steps: []*runwaymq.StepResult{
					{StepId: "step-1", Outputs: []*runwaymq.StepOutput{{Id: "abc123"}}},
					{StepId: "step-2", Outputs: []*runwaymq.StepOutput{{Id: "def456"}}},
				},
			},
			publishErr:    fmt.Errorf("publish failed"),
			wantErr:       true,
			wantCompleted: 1,
		},
		{
			name:     "conflict logs no completed line",
			mergeErr: fmt.Errorf("conflict: %w", merger.ErrConflict),
		},
		{
			name: "conflict after partial landing reports the landed revisions",
			mergeResult: &runwaymq.MergeResult{
				Steps: []*runwaymq.StepResult{
					{StepId: "step-1", Outputs: []*runwaymq.StepOutput{{Id: "abc123"}}},
				},
			},
			mergeErr:      fmt.Errorf("conflict: %w", merger.ErrConflict),
			wantLanded:    []interface{}{"abc123"},
			wantLandedMsg: "merge conflict detected",
		},
		{
			name: "invalid request after partial landing reports the landed revisions",
			mergeResult: &runwaymq.MergeResult{
				Steps: []*runwaymq.StepResult{
					{StepId: "step-1", Outputs: []*runwaymq.StepOutput{{Id: "abc123"}}},
				},
			},
			mergeErr:      fmt.Errorf("head moved: %w", merger.ErrInvalidRequest),
			wantLanded:    []interface{}{"abc123"},
			wantLandedMsg: "invalid merge request",
		},
		{
			name:     "invalid request logs no completed line",
			mergeErr: fmt.Errorf("bad: %w", merger.ErrInvalidRequest),
		},
		{
			name:     "infra error logs no completed line",
			mergeErr: fmt.Errorf("boom"),
			wantErr:  true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			m := mergermock.NewMockMerger(ctrl)
			m.EXPECT().Merge(gomock.Any(), gomock.Any()).Return(tt.mergeResult, tt.mergeErr)
			factory := mergermock.NewMockFactory(ctrl)
			factory.EXPECT().For(merger.Config{QueueName: testQueue}).Return(m, nil)
			registry, _ := newRegistry(t, ctrl, tt.publishErr)

			core, logs := observer.New(zapcore.DebugLevel)
			controller := newController(t, factory, registry)
			controller.logger = zap.New(core).Sugar()

			req := &runwaymq.MergeRequest{Id: testID, QueueName: testQueue, Steps: steps}
			delivery := newDelivery(t, ctrl, requestPayload(t, req))
			err := controller.Process(context.Background(), delivery)
			require.Equal(t, tt.wantErr, err != nil)

			if tt.wantLanded != nil {
				failures := logs.FilterMessage(tt.wantLandedMsg).All()
				require.Len(t, failures, 1)
				assert.Equal(t, zapcore.InfoLevel, failures[0].Level)
				assert.Equal(t, tt.wantLanded, failures[0].ContextMap()["revisions"])
				assert.EqualValues(t, 1, failures[0].ContextMap()["attempt"])
			}

			completed := logs.FilterMessage("merge completed").All()
			require.Len(t, completed, tt.wantCompleted)
			if tt.wantCompleted == 0 {
				return
			}
			assert.Equal(t, zapcore.InfoLevel, completed[0].Level)
			fields := completed[0].ContextMap()
			assert.Equal(t, testID, fields["id"])
			assert.Equal(t, testQueue, fields["queue_name"])
			assert.EqualValues(t, 2, fields["step_count"])
			assert.EqualValues(t, 1, fields["attempt"])
			assert.Equal(t, []interface{}{"SQUASH_REBASE"}, fields["strategies"])
			assert.Equal(t, []interface{}{"abc123", "def456"}, fields["revisions"])
		})
	}
}
