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
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/uber-go/tally"
	runwaymq "github.com/uber/submitqueue/api/runway/messagequeue"
	runwaypb "github.com/uber/submitqueue/api/runway/messagequeue/protopb"
	"github.com/uber/submitqueue/platform/base/failure"
	entityqueue "github.com/uber/submitqueue/platform/base/messagequeue"
	"github.com/uber/submitqueue/platform/consumer"
	consumermock "github.com/uber/submitqueue/platform/consumer/mock"
	queuemock "github.com/uber/submitqueue/platform/extension/messagequeue/mock"
	"github.com/uber/submitqueue/runway/controller/merge"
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

// publishedMsg captures a message published to the signal topic.
type publishedMsg struct {
	topic string
	msg   entityqueue.Message
}

func newDelivery(
	t *testing.T,
	ctrl *gomock.Controller,
	payload []byte,
	meta map[string]string,
	recordedFailure failure.Failure,
	failed bool,
) *consumermock.MockDelivery {
	t.Helper()
	return newDeliveryAttempt(t, ctrl, 1, payload, meta, recordedFailure, failed)
}

func newDeliveryAttempt(
	t *testing.T,
	ctrl *gomock.Controller,
	attempt int,
	payload []byte,
	meta map[string]string,
	recordedFailure failure.Failure,
	failed bool,
) *consumermock.MockDelivery {
	t.Helper()
	msg := entityqueue.NewMessage(testID, payload, testPartitionKey, nil)
	msg.Tenant = testQueue
	d := consumermock.NewMockDelivery(ctrl)
	d.EXPECT().Message().Return(msg).AnyTimes()
	d.EXPECT().Metadata().Return(meta).AnyTimes()
	d.EXPECT().Attempt().Return(attempt).AnyTimes()
	d.EXPECT().Failure().Return(recordedFailure, failed).AnyTimes()
	return d
}

// newRegistry builds a registry whose signal-topic publisher records every
// message it receives into the returned slice pointer.
func newRegistry(t *testing.T, ctrl *gomock.Controller) (consumer.TopicRegistry, *[]publishedMsg) {
	t.Helper()
	var published []publishedMsg
	pub := queuemock.NewMockPublisher(ctrl)
	pub.EXPECT().Publish(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, topic string, msg entityqueue.Message) error {
			published = append(published, publishedMsg{topic: topic, msg: msg})
			return nil
		},
	).AnyTimes()

	q := queuemock.NewMockQueue(ctrl)
	q.EXPECT().Publisher().Return(pub).AnyTimes()

	registry, err := consumer.NewTopicRegistry([]consumer.TopicConfig{
		{Key: runwaymq.TopicKeyMergeSignal, Name: "merge-signal", Queue: q},
	})
	require.NoError(t, err)
	return registry, &published
}

func newController(t *testing.T, registry consumer.TopicRegistry) *Controller {
	t.Helper()
	return newControllerWithMerger(t, registry, nil)
}

func newControllerWithMerger(t *testing.T, registry consumer.TopicRegistry, factory merger.Factory) *Controller {
	t.Helper()
	return NewController(Params{
		Logger:         zaptest.NewLogger(t).Sugar(),
		Scope:          tally.NoopScope,
		Registry:       registry,
		TopicKey:       TopicKey(runwaymq.TopicKeyMerge),
		SignalTopicKey: runwaymq.TopicKeyMergeSignal,
		ConsumerGroup:  "runway-merge-dlq",
		MergerFactory:  factory,
	})
}

func mergeRequestPayload(t *testing.T) []byte {
	t.Helper()
	req := &runwaymq.MergeRequest{
		Id:        testID,
		QueueName: testQueue,
		Steps:     []*runwaymq.MergeStep{{StepId: "step-1"}},
	}
	payload, err := runwaymq.Marshal(req)
	require.NoError(t, err)
	return payload
}

func TestProcess_DecodableRepublishesFailure(t *testing.T) {
	payload := mergeRequestPayload(t)
	tests := []struct {
		name            string
		recordedFailure failure.Failure
		failed          bool
		metadata        map[string]string
		wantReason      string
	}{
		{
			name:            "portable failure overrides conflicting legacy metadata",
			recordedFailure: failure.New("git provider rejected the push"),
			failed:          true,
			metadata: map[string]string{
				"dlq.last_error":     "legacy metadata reason",
				"dlq.original_topic": "runway-merge",
			},
			wantReason: "dead-lettered: git provider rejected the push",
		},
		{
			name:   "legacy metadata is used when portable failure is absent",
			failed: false,
			metadata: map[string]string{
				"dlq.last_error":     "boom: connection refused",
				"dlq.original_topic": "runway-merge",
			},
			wantReason: "dead-lettered: boom: connection refused",
		},
		{
			name:       "default is used when no failure reason is available",
			failed:     false,
			metadata:   map[string]string{"dlq.original_topic": "runway-merge"},
			wantReason: "dead-lettered: runway failed to process the merge request",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			registry, published := newRegistry(t, ctrl)
			controller := newController(t, registry)
			delivery := newDelivery(t, ctrl, payload, tt.metadata, tt.recordedFailure, tt.failed)

			require.NoError(t, controller.Process(context.Background(), delivery))

			require.Len(t, *published, 1)
			got := (*published)[0]
			assert.Equal(t, "merge-signal", got.topic)
			assert.Equal(t, testID+"/dlq", got.msg.ID)
			assert.Equal(t, testPartitionKey, got.msg.PartitionKey)
			assert.Equal(t, testQueue, got.msg.Tenant)

			result := &runwaymq.MergeResult{}
			require.NoError(t, runwaymq.Unmarshal(got.msg.Payload, result))
			assert.Equal(t, testID, result.Id)
			assert.Equal(t, testQueue, result.QueueName)
			assert.Equal(t, runwaypb.Outcome_FAILED, result.Outcome)
			assert.Equal(t, tt.wantReason, result.Reason)
		})
	}
}

func TestProcess_UndecodableAcksAndPublishesNothing(t *testing.T) {
	ctrl := gomock.NewController(t)
	registry, published := newRegistry(t, ctrl)
	controller := newController(t, registry)

	delivery := newDelivery(
		t,
		ctrl,
		[]byte("{bad"),
		map[string]string{"dlq.original_topic": "runway-merge"},
		failure.Failure{},
		false,
	)

	require.NoError(t, controller.Process(context.Background(), delivery))
	assert.Empty(t, *published)
}

func TestProcess_TenantPayloadQueueMismatchAcksAndPublishesNothing(t *testing.T) {
	ctrl := gomock.NewController(t)
	registry, published := newRegistry(t, ctrl)
	controller := newController(t, registry)

	req := &runwaymq.MergeRequest{Id: testID, QueueName: testQueue}
	payload, err := runwaymq.Marshal(req)
	require.NoError(t, err)
	msg := entityqueue.NewMessage(testID, payload, testPartitionKey, nil)
	msg.Tenant = "other-queue"
	d := consumermock.NewMockDelivery(ctrl)
	d.EXPECT().Message().Return(msg).AnyTimes()
	d.EXPECT().Metadata().Return(map[string]string{"dlq.original_topic": "runway-merge"}).AnyTimes()

	require.NoError(t, controller.Process(context.Background(), d))
	assert.Empty(t, *published)
}

func TestProcess_AsksMergerWhetherRequestLanded(t *testing.T) {
	infra := errors.New("remote unreachable")
	tests := []struct {
		name        string
		landed      bool
		landedErr   error
		factoryErr  error
		attempt     int
		wantRetry   bool
		wantOutcome runwaypb.Outcome
		wantReason  string
	}{
		{name: "landed", landed: true, attempt: 1, wantOutcome: runwaypb.Outcome_SUCCEEDED},
		{name: "not landed", attempt: 1, wantOutcome: runwaypb.Outcome_FAILED, wantReason: "not found on the target"},
		{name: "merger fails", landedErr: infra, attempt: 1, wantRetry: true},
		{name: "merger still fails on the last delivery", landedErr: infra, attempt: maxLandedCheckDeliveries, wantOutcome: runwaypb.Outcome_FAILED, wantReason: infra.Error()},
		{name: "merger fails for the first time after failed publishes used up the deliveries", landedErr: infra, attempt: maxLandedCheckDeliveries + 3, wantOutcome: runwaypb.Outcome_FAILED, wantReason: infra.Error()},
		{name: "merger answers on the last delivery", landed: true, attempt: maxLandedCheckDeliveries, wantOutcome: runwaypb.Outcome_SUCCEEDED},
		{name: "merger refuses the request", landedErr: fmt.Errorf("bad: %w", merger.ErrInvalidRequest), attempt: 1, wantOutcome: runwaypb.Outcome_FAILED, wantReason: "could not check"},
		{name: "no merger for the queue", factoryErr: errors.New("unknown queue"), attempt: 1, wantRetry: true},
		{name: "still no merger on the last delivery", factoryErr: errors.New("unknown queue"), attempt: maxLandedCheckDeliveries, wantOutcome: runwaypb.Outcome_FAILED, wantReason: "unknown queue"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			m := mergermock.NewMockMerger(ctrl)
			m.EXPECT().HasLanded(gomock.Any(), gomock.Any()).Return(tt.landed, tt.landedErr).AnyTimes()
			factory := mergermock.NewMockFactory(ctrl)
			factory.EXPECT().For(merger.Config{QueueName: testQueue}).Return(m, tt.factoryErr)
			registry, published := newRegistry(t, ctrl)
			delivery := newDeliveryAttempt(t, ctrl, tt.attempt, mergeRequestPayload(t), nil, failure.New("queue unavailable"), true)

			err := newControllerWithMerger(t, registry, factory).Process(context.Background(), delivery)
			if tt.wantRetry {
				require.Error(t, err)
				assert.Empty(t, *published)
				return
			}
			require.NoError(t, err)
			require.Len(t, *published, 1)
			assert.Equal(t, testID+"/dlq", (*published)[0].msg.ID)
			result := &runwaymq.MergeResult{}
			require.NoError(t, runwaymq.Unmarshal((*published)[0].msg.Payload, result))
			assert.Equal(t, tt.wantOutcome, result.Outcome)
			assert.Equal(t, testID, result.Id)
			assert.Equal(t, testQueue, result.QueueName)
			if tt.wantOutcome == runwaypb.Outcome_SUCCEEDED {
				assert.Empty(t, result.Reason)
				require.Len(t, result.Steps, 1)
				assert.Equal(t, "step-1", result.Steps[0].StepId)
				return
			}
			assert.Contains(t, result.Reason, "dead-lettered: queue unavailable")
			assert.Contains(t, result.Reason, tt.wantReason)
		})
	}
}

// The merge controller's answer carries the bare request ID and the
// reconciler's carries "/dlq", so the publisher can fail only the former.
func TestProcess_MergeLandedButItsAnswerWasNeverPublished(t *testing.T) {
	ctrl := gomock.NewController(t)
	landed := false
	m := mergermock.NewMockMerger(ctrl)
	m.EXPECT().Merge(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, req *runwaymq.MergeRequest) (*runwaymq.MergeResult, error) {
			landed = true
			return &runwaymq.MergeResult{Id: req.GetId(), Outcome: runwaypb.Outcome_SUCCEEDED}, nil
		},
	).AnyTimes()
	m.EXPECT().HasLanded(gomock.Any(), gomock.Any()).DoAndReturn(
		func(context.Context, *runwaymq.MergeRequest) (bool, error) { return landed, nil },
	)
	factory := mergermock.NewMockFactory(ctrl)
	factory.EXPECT().For(merger.Config{QueueName: testQueue}).Return(m, nil).AnyTimes()

	var answers []*runwaymq.MergeResult
	pub := queuemock.NewMockPublisher(ctrl)
	pub.EXPECT().Publish(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, _ string, msg entityqueue.Message) error {
			if msg.ID == testID {
				return errors.New("queue unavailable")
			}
			result := &runwaymq.MergeResult{}
			require.NoError(t, runwaymq.Unmarshal(msg.Payload, result))
			answers = append(answers, result)
			return nil
		},
	).AnyTimes()
	q := queuemock.NewMockQueue(ctrl)
	q.EXPECT().Publisher().Return(pub).AnyTimes()
	registry, err := consumer.NewTopicRegistry([]consumer.TopicConfig{
		{Key: runwaymq.TopicKeyMergeSignal, Name: "merge-signal", Queue: q},
	})
	require.NoError(t, err)

	primary := merge.NewController(merge.Params{
		Logger:        zaptest.NewLogger(t).Sugar(),
		Scope:         tally.NoopScope,
		MergerFactory: factory,
		Registry:      registry,
		TopicKey:      runwaymq.TopicKeyMerge,
		ConsumerGroup: "runway-merge",
	})
	delivery := newDelivery(t, ctrl, mergeRequestPayload(t), nil, failure.Failure{}, false)
	for range 3 {
		require.Error(t, primary.Process(context.Background(), delivery))
	}
	require.NoError(t, newControllerWithMerger(t, registry, factory).Process(context.Background(), delivery))

	require.Len(t, answers, 1)
	assert.Equal(t, runwaypb.Outcome_SUCCEEDED, answers[0].Outcome)
}
