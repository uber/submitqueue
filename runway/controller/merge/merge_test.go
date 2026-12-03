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
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/uber-go/tally"
	runwaymq "github.com/uber/submitqueue/api/runway/messagequeue"
	runwaypb "github.com/uber/submitqueue/api/runway/messagequeue/protopb"
	entityqueue "github.com/uber/submitqueue/platform/base/messagequeue"
	"github.com/uber/submitqueue/platform/consumer"
	consumermock "github.com/uber/submitqueue/platform/consumer/mock"
	queuemock "github.com/uber/submitqueue/platform/extension/messagequeue/mock"
	"github.com/uber/submitqueue/runway/extension/merger"
	mergermock "github.com/uber/submitqueue/runway/extension/merger/mock"
	"go.uber.org/mock/gomock"
	"go.uber.org/zap/zaptest"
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

func TestProcess_FailureKind(t *testing.T) {
	tests := []struct {
		name        string
		err         error
		wantKind    runwaypb.FailureKind
		wantFiles   []string
		wantCounter string
	}{
		{
			name:        "conflict naming its files",
			err:         &merger.ConflictError{Files: []string{"foo.go"}, Err: fmt.Errorf("conflict in foo.go: %w", merger.ErrConflict)},
			wantKind:    runwaypb.FailureKind_FAILURE_KIND_CONFLICT,
			wantFiles:   []string{"foo.go"},
			wantCounter: "merge_conflicts",
		},
		{
			name:        "conflict without files",
			err:         fmt.Errorf("conflict: %w", merger.ErrConflict),
			wantKind:    runwaypb.FailureKind_FAILURE_KIND_CONFLICT,
			wantCounter: "merge_conflicts",
		},
		{
			name:        "invalid request",
			err:         fmt.Errorf("bad strategy: %w", merger.ErrInvalidRequest),
			wantKind:    runwaypb.FailureKind_FAILURE_KIND_INVALID_REQUEST,
			wantCounter: "invalid_requests",
		},
		{
			name:        "rejected merge is terminal but not a conflict",
			err:         fmt.Errorf("promote target moved: %w", merger.ErrRejected),
			wantKind:    runwaypb.FailureKind_FAILURE_KIND_UNSPECIFIED,
			wantCounter: "merge_rejections",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			m := mergermock.NewMockMerger(ctrl)
			m.EXPECT().Merge(gomock.Any(), gomock.Any()).Return(nil, tt.err)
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
			scope := tally.NewTestScope("", nil)
			controller := NewController(Params{
				Logger:        zaptest.NewLogger(t).Sugar(),
				Scope:         scope,
				MergerFactory: factory,
				Registry:      registry,
				TopicKey:      runwaymq.TopicKeyMerge,
				ConsumerGroup: "runway-merge",
			})
			req := &runwaymq.MergeRequest{Id: testID, QueueName: testQueue, Steps: []*runwaymq.MergeStep{{StepId: "step-1"}}}

			require.NoError(t, controller.Process(context.Background(), newDelivery(t, ctrl, requestPayload(t, req))))

			result := &runwaymq.MergeResult{}
			require.NoError(t, runwaymq.Unmarshal(gotPayload, result))
			assert.Equal(t, runwaypb.Outcome_FAILED, result.Outcome)
			assert.Equal(t, tt.wantKind, result.FailureKind)
			assert.Equal(t, tt.wantFiles, result.ConflictingFiles)
			var terminalCounters []string
			for _, counter := range scope.Snapshot().Counters() {
				for _, name := range []string{"merge_conflicts", "invalid_requests", "merge_rejections"} {
					if strings.HasSuffix(counter.Name(), "."+name) {
						terminalCounters = append(terminalCounters, name)
					}
				}
			}
			assert.Equal(t, []string{tt.wantCounter}, terminalCounters)
		})
	}
}
