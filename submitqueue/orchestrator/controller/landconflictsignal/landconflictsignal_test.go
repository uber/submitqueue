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

package landconflictsignal

import (
	"context"
	"fmt"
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
	sqmq "github.com/uber/submitqueue/submitqueue/core/messagequeue"
	"github.com/uber/submitqueue/submitqueue/core/topickey"
	"github.com/uber/submitqueue/submitqueue/entity"
	storagemock "github.com/uber/submitqueue/submitqueue/extension/storage/mock"
	orchstoragemock "github.com/uber/submitqueue/submitqueue/orchestrator/extension/storage/mock"
	"go.uber.org/mock/gomock"
	"go.uber.org/zap/zaptest"
)

func requestWithState(request entity.Request, state entity.RequestState) entity.Request {
	request.State = state
	return request
}

func resultPayload(t *testing.T, res runwaymq.MergeResult) []byte {
	if res.QueueName == "" {
		res.QueueName = testQueue
	}
	payload, err := runwaymq.Marshal(&res)
	require.NoError(t, err)
	return payload
}

func newDelivery(ctrl *gomock.Controller, msg entityqueue.Message) *consumermock.MockDelivery {
	msg.Tenant = testQueue
	d := consumermock.NewMockDelivery(ctrl)
	d.EXPECT().Message().Return(msg).AnyTimes()
	d.EXPECT().Attempt().Return(1).AnyTimes()
	return d
}

const (
	testRequestID = "1"
	testQueue     = "test-queue"
)

func TestProcess_RejectsTenantPayloadQueueMismatch(t *testing.T) {
	ctrl := gomock.NewController(t)
	store := orchstoragemock.NewMockStorage(ctrl)
	storageFactory := orchstoragemock.NewMockFactory(ctrl)
	storageFactory.EXPECT().For(gomock.Any()).Return(store, nil).AnyTimes()

	controller := NewController(zaptest.NewLogger(t).Sugar(), tally.NoopScope, storageFactory, consumer.TopicRegistry{},
		runwaymq.TopicKeyMergeConflictCheckSignal, "orchestrator-landconflictsignal")
	res := runwaymq.MergeResult{Id: testRequestID, Outcome: runwaypb.Outcome_SUCCEEDED}
	msg := entityqueue.NewMessage(testRequestID, resultPayload(t, res), testQueue, nil)
	msg.Tenant = "other-queue"
	d := consumermock.NewMockDelivery(ctrl)
	d.EXPECT().Message().Return(msg).AnyTimes()

	require.Error(t, controller.Process(context.Background(), d))
}

func TestProcess_LandablePublishesToBatch(t *testing.T) {
	ctrl := gomock.NewController(t)

	reqStore := storagemock.NewMockRequestStore(ctrl)
	request := entity.Request{ID: testRequestID, Queue: testQueue, State: entity.RequestStateStarted, Version: 1}
	reqStore.EXPECT().Get(gomock.Any(), testRequestID).Return(request, nil)
	reqStore.EXPECT().Update(gomock.Any(), requestWithState(request, entity.RequestStateValidated), int32(1), int32(2)).Return(nil)

	store := orchstoragemock.NewMockStorage(ctrl)
	store.EXPECT().GetRequestStore().Return(reqStore).AnyTimes()

	var gotTopics []string
	var gotPayloads [][]byte
	pub := queuemock.NewMockPublisher(ctrl)
	pub.EXPECT().Publish(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, topic string, msg entityqueue.Message) error {
			gotTopics = append(gotTopics, topic)
			gotPayloads = append(gotPayloads, msg.Payload)
			return nil
		},
	).Times(2)
	q := queuemock.NewMockQueue(ctrl)
	q.EXPECT().Publisher().Return(pub).AnyTimes()
	registry, err := consumer.NewTopicRegistry(
		[]consumer.TopicConfig{
			{Key: topickey.TopicKeyBatch, Name: "batch", Queue: q},
			{Key: topickey.TopicKeyLog, Name: "log", Queue: q},
		},
	)
	require.NoError(t, err)

	storageFactory := orchstoragemock.NewMockFactory(ctrl)
	storageFactory.EXPECT().For(gomock.Any()).Return(store, nil).AnyTimes()

	controller := NewController(zaptest.NewLogger(t).Sugar(), tally.NoopScope, storageFactory, registry,
		runwaymq.TopicKeyMergeConflictCheckSignal, "orchestrator-landconflictsignal")

	res := runwaymq.MergeResult{Id: testRequestID, Outcome: runwaypb.Outcome_SUCCEEDED}
	msg := entityqueue.NewMessage(testRequestID, resultPayload(t, res), testQueue, nil)
	require.NoError(t, controller.Process(context.Background(), newDelivery(ctrl, msg)))

	require.Len(t, gotTopics, 2)

	// First publish: validated log entry.
	assert.Equal(t, "log", gotTopics[0])
	logEntry, err := sqmq.UnmarshalRequestLog(gotPayloads[0])
	require.NoError(t, err)
	assert.Equal(t, entity.RequestStatusValidated, logEntry.Status)
	assert.Equal(t, int32(2), logEntry.RequestVersion)

	// Second publish: request ID to batch topic.
	assert.Equal(t, "batch", gotTopics[1])
	rid, err := sqmq.UnmarshalRequestID(sqmq.TopicKeyBatch, gotPayloads[1])
	require.NoError(t, err)
	assert.Equal(t, testRequestID, rid.ID)
}

func TestProcess_NotLandableMarksRequestError(t *testing.T) {
	tests := []struct {
		name         string
		kind         runwaypb.FailureKind
		files        []string
		wantCategory entity.FailureCategory
		wantFiles    string
	}{
		{name: "unclassified failure", wantCategory: entity.FailureCategoryLandFailed},
		{name: "invalid request", kind: runwaypb.FailureKind_FAILURE_KIND_INVALID_REQUEST, wantCategory: entity.FailureCategoryLandFailed},
		{
			name:         "conflict naming its files",
			kind:         runwaypb.FailureKind_FAILURE_KIND_CONFLICT,
			files:        []string{"foo.go", "bar.go"},
			wantCategory: entity.FailureCategoryMergeConflict,
			wantFiles:    "foo.go\nbar.go",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)

			reqStore := storagemock.NewMockRequestStore(ctrl)
			request := entity.Request{ID: testRequestID, Queue: testQueue, State: entity.RequestStateStarted, Version: 1}
			reqStore.EXPECT().Get(gomock.Any(), testRequestID).Return(request, nil).Times(2)
			// The request is driven to terminal Error inline (version 1 -> 2).
			reqStore.EXPECT().Update(gomock.Any(), requestWithState(request, entity.RequestStateError), int32(1), int32(2)).Return(nil)

			store := orchstoragemock.NewMockStorage(ctrl)
			store.EXPECT().GetRequestStore().Return(reqStore).AnyTimes()

			// One publish is expected — the terminal log entry to the log topic. A publish
			// to the batch topic would be a bug (gomock fails on the unexpected 2nd call).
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
			registry, err := consumer.NewTopicRegistry(
				[]consumer.TopicConfig{
					{Key: topickey.TopicKeyBatch, Name: "batch", Queue: q},
					{Key: topickey.TopicKeyLog, Name: "log", Queue: q},
				},
			)
			require.NoError(t, err)

			storageFactory := orchstoragemock.NewMockFactory(ctrl)
			storageFactory.EXPECT().For(gomock.Any()).Return(store, nil).AnyTimes()

			controller := NewController(zaptest.NewLogger(t).Sugar(), tally.NoopScope, storageFactory, registry,
				runwaymq.TopicKeyMergeConflictCheckSignal, "orchestrator-landconflictsignal")

			res := runwaymq.MergeResult{Id: testRequestID, Outcome: runwaypb.Outcome_FAILED, Reason: "conflict in foo.go", FailureKind: tt.kind, ConflictingFiles: tt.files}
			msg := entityqueue.NewMessage(testRequestID, resultPayload(t, res), testQueue, nil)
			// Not-landable is an expected terminal outcome, so Process acks (no error).
			require.NoError(t, controller.Process(context.Background(), newDelivery(ctrl, msg)))

			// The single publish is the terminal log entry carrying the conflict reason.
			assert.Equal(t, "log", gotTopic)
			logEntry, err := sqmq.UnmarshalRequestLog(gotPayload)
			require.NoError(t, err)
			assert.Equal(t, entity.RequestStatusError, logEntry.Status)
			assert.Equal(t, int32(2), logEntry.RequestVersion)
			assert.Equal(t, "conflict in foo.go", logEntry.LastError)
			assert.Equal(t, string(tt.wantCategory), logEntry.Metadata[entity.RequestLogMetadataKeyFailureCategory])
			assert.Equal(t, tt.wantFiles, logEntry.Metadata[entity.RequestLogMetadataKeyConflictingFiles])
			assert.Equal(t, string(entity.RequestStatusValidating), logEntry.Metadata[entity.RequestLogMetadataKeyStage])
		})
	}
}

func TestFailRequest_UpdateFailureLeavesRequestUnchanged(t *testing.T) {
	ctrl := gomock.NewController(t)

	request := entity.Request{ID: testRequestID, Queue: testQueue, State: entity.RequestStateStarted, Version: 1}
	reqStore := storagemock.NewMockRequestStore(ctrl)
	reqStore.EXPECT().Get(gomock.Any(), testRequestID).Return(request, nil)
	reqStore.EXPECT().Update(gomock.Any(), requestWithState(request, entity.RequestStateError), int32(1), int32(2)).Return(fmt.Errorf("db down"))

	store := orchstoragemock.NewMockStorage(ctrl)
	store.EXPECT().GetRequestStore().Return(reqStore).Times(2)

	storageFactory := orchstoragemock.NewMockFactory(ctrl)
	storageFactory.EXPECT().For(gomock.Any()).Return(store, nil).AnyTimes()

	controller := NewController(zaptest.NewLogger(t).Sugar(), tally.NoopScope, storageFactory, consumer.TopicRegistry{},
		runwaymq.TopicKeyMergeConflictCheckSignal, "orchestrator-landconflictsignal")

	err := controller.failRequest(context.Background(), store, request, &runwaymq.MergeResult{Id: testRequestID, Outcome: runwaypb.Outcome_FAILED, Reason: "conflict"})
	require.Error(t, err)
	assert.Equal(t, entity.RequestStateStarted, request.State)
	assert.Equal(t, int32(1), request.Version)
}

func TestProcess_HaltedRequestSkips(t *testing.T) {
	ctrl := gomock.NewController(t)

	reqStore := storagemock.NewMockRequestStore(ctrl)
	reqStore.EXPECT().Get(gomock.Any(), testRequestID).Return(
		entity.Request{ID: testRequestID, Queue: testQueue, State: entity.RequestStateCancelled, Version: 4}, nil)

	store := orchstoragemock.NewMockStorage(ctrl)
	store.EXPECT().GetRequestStore().Return(reqStore).AnyTimes()

	// No publish: gomock fails if a batch publish runs for a halted request.
	pub := queuemock.NewMockPublisher(ctrl)
	q := queuemock.NewMockQueue(ctrl)
	q.EXPECT().Publisher().Return(pub).AnyTimes()
	registry, err := consumer.NewTopicRegistry(
		[]consumer.TopicConfig{{Key: topickey.TopicKeyBatch, Name: "batch", Queue: q}},
	)
	require.NoError(t, err)

	storageFactory := orchstoragemock.NewMockFactory(ctrl)
	storageFactory.EXPECT().For(gomock.Any()).Return(store, nil).AnyTimes()

	controller := NewController(zaptest.NewLogger(t).Sugar(), tally.NoopScope, storageFactory, registry,
		runwaymq.TopicKeyMergeConflictCheckSignal, "orchestrator-landconflictsignal")

	res := runwaymq.MergeResult{Id: testRequestID, Outcome: runwaypb.Outcome_SUCCEEDED}
	msg := entityqueue.NewMessage(testRequestID, resultPayload(t, res), testQueue, nil)
	require.NoError(t, controller.Process(context.Background(), newDelivery(ctrl, msg)))
}

func TestProcess_ErrorRequestResendsTerminalLog(t *testing.T) {
	tests := []struct {
		name          string
		result        runwaymq.MergeResult
		wantLastError string
		wantCategory  entity.FailureCategory
		wantFiles     string
	}{
		{
			name:          "a redelivered failure says why",
			result:        runwaymq.MergeResult{Id: testRequestID, Outcome: runwaypb.Outcome_FAILED, Reason: "conflict in foo.go"},
			wantLastError: "conflict in foo.go",
			wantCategory:  entity.FailureCategoryLandFailed,
		},
		{
			name: "a redelivered conflict names its files",
			result: runwaymq.MergeResult{
				Id: testRequestID, Outcome: runwaypb.Outcome_FAILED, Reason: "merge conflict",
				FailureKind: runwaypb.FailureKind_FAILURE_KIND_CONFLICT, ConflictingFiles: []string{"a.go", "b.go"},
			},
			wantLastError: "merge conflict",
			wantCategory:  entity.FailureCategoryMergeConflict,
			wantFiles:     "a.go\nb.go",
		},
		{
			name:   "a success cannot say why the request failed",
			result: runwaymq.MergeResult{Id: testRequestID, Outcome: runwaypb.Outcome_SUCCEEDED},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			reqStore := storagemock.NewMockRequestStore(ctrl)
			reqStore.EXPECT().Get(gomock.Any(), testRequestID).Return(
				entity.Request{ID: testRequestID, Queue: testQueue, State: entity.RequestStateError, Version: 2}, nil)
			store := orchstoragemock.NewMockStorage(ctrl)
			store.EXPECT().GetRequestStore().Return(reqStore).AnyTimes()

			var logs []entity.RequestLog
			pub := queuemock.NewMockPublisher(ctrl)
			pub.EXPECT().Publish(gomock.Any(), "log", gomock.Any()).DoAndReturn(
				func(_ context.Context, _ string, msg entityqueue.Message) error {
					logEntry, err := sqmq.UnmarshalRequestLog(msg.Payload)
					require.NoError(t, err)
					logs = append(logs, logEntry)
					return nil
				},
			)
			q := queuemock.NewMockQueue(ctrl)
			q.EXPECT().Publisher().Return(pub).AnyTimes()
			registry, err := consumer.NewTopicRegistry([]consumer.TopicConfig{{Key: topickey.TopicKeyLog, Name: "log", Queue: q}})
			require.NoError(t, err)
			storageFactory := orchstoragemock.NewMockFactory(ctrl)
			storageFactory.EXPECT().For(gomock.Any()).Return(store, nil).AnyTimes()
			controller := NewController(zaptest.NewLogger(t).Sugar(), tally.NoopScope, storageFactory, registry,
				runwaymq.TopicKeyMergeConflictCheckSignal, "orchestrator-landconflictsignal")

			msg := entityqueue.NewMessage(testRequestID, resultPayload(t, tt.result), testQueue, nil)
			require.NoError(t, controller.Process(context.Background(), newDelivery(ctrl, msg)))

			require.Len(t, logs, 1)
			assert.Equal(t, entity.RequestStatusError, logs[0].Status)
			assert.Equal(t, int32(2), logs[0].RequestVersion)
			assert.Equal(t, tt.wantLastError, logs[0].LastError)
			assert.Equal(t, "true", logs[0].Metadata[entity.RequestLogMetadataKeyResent])
			assert.Equal(t, string(tt.wantCategory), logs[0].Metadata[entity.RequestLogMetadataKeyFailureCategory])
			assert.Equal(t, tt.wantFiles, logs[0].Metadata[entity.RequestLogMetadataKeyConflictingFiles])
		})
	}
}
