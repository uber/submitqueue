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

package speculate

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/uber-go/tally"
	"github.com/uber/submitqueue/platform/base/failure"
	entityqueue "github.com/uber/submitqueue/platform/base/messagequeue"
	"github.com/uber/submitqueue/platform/consumer"
	consumermock "github.com/uber/submitqueue/platform/consumer/mock"
	queuemock "github.com/uber/submitqueue/platform/extension/messagequeue/mock"
	"github.com/uber/submitqueue/platform/metrics"
	"github.com/uber/submitqueue/submitqueue/core/dependencyobservation"
	sqmq "github.com/uber/submitqueue/submitqueue/core/messagequeue"
	"github.com/uber/submitqueue/submitqueue/core/topickey"
	"github.com/uber/submitqueue/submitqueue/entity"
	speculatormock "github.com/uber/submitqueue/submitqueue/extension/speculation/speculator/mock"
	"github.com/uber/submitqueue/submitqueue/extension/storage"
	storagemock "github.com/uber/submitqueue/submitqueue/extension/storage/mock"
	orchstoragemock "github.com/uber/submitqueue/submitqueue/orchestrator/extension/storage/mock"
	"go.uber.org/mock/gomock"
	"go.uber.org/zap/zaptest"
)

// listsInFlight makes the queue read return exactly these batches: each is
// filed under its state's membership bucket and hydrated back through the
// batch store. With no arguments the run is quiet — the queue lists no
// in-flight batches, so the run returns before reading any path set or asking
// the Speculator; run_test.go covers the run itself.
func (h *procHarness) listsInFlight(batches ...entity.Batch) {
	h.queueStates.EXPECT().List(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, state entity.BatchState) ([]entity.QueueBatchState, error) {
			var records []entity.QueueBatchState
			for _, b := range batches {
				if b.State == state {
					records = append(records, entity.QueueBatchState{Queue: b.Queue, State: state, BatchID: b.ID})
				}
			}
			return records, nil
		},
	).AnyTimes()
	for _, b := range batches {
		h.batches.EXPECT().Get(gomock.Any(), b.ID).Return(b, nil).AnyTimes()
	}
}

func batchIDPayload(t *testing.T, id string) []byte {
	t.Helper()
	payload, err := sqmq.MarshalID(sqmq.TopicKeySpeculate, id, "test-queue")
	require.NoError(t, err)
	return payload
}

func testBatch(state entity.BatchState, deps ...string) entity.Batch {
	return entity.Batch{
		ID:           "1",
		Queue:        "test-queue",
		Contains:     []string{"1"},
		Dependencies: deps,
		State:        state,
		Version:      1,
	}
}

// procHarness wires a controller and records which topics were published to.
type procHarness struct {
	controller  *Controller
	batches     *storagemock.MockBatchStore
	queueStates *storagemock.MockQueueBatchStateStore
	pathSets    *storagemock.MockSpeculationPathSetStore
	pathBuilds  *storagemock.MockPathBuildStore
	builds      *storagemock.MockBuildStore
	saw         []entity.Batch
	published   []string
	// logs holds the request-log entries this run reported to batch members,
	// kept apart from published so pipeline assertions stay about the pipeline.
	logs []entity.RequestLog
	// observations are private read-model messages, not public request history.
	observations []entity.BatchDependencies
}

func newProcHarness(t *testing.T, ctrl *gomock.Controller, publishErr error) *procHarness {
	t.Helper()
	h := &procHarness{}
	spec := speculatormock.NewMockSpeculator(ctrl)
	spec.EXPECT().Speculate(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, batches []entity.Batch, _ []entity.SpeculationPathSet) ([]entity.Speculation, error) {
		h.saw = append(h.saw, batches...)
		return nil, nil
	}).AnyTimes()

	h.batches = storagemock.NewMockBatchStore(ctrl)
	h.queueStates = storagemock.NewMockQueueBatchStateStore(ctrl)
	h.queueStates.EXPECT().Put(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	h.queueStates.EXPECT().Delete(gomock.Any(), gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	h.pathSets = storagemock.NewMockSpeculationPathSetStore(ctrl)
	h.pathBuilds = storagemock.NewMockPathBuildStore(ctrl)
	h.builds = storagemock.NewMockBuildStore(ctrl)

	store := orchstoragemock.NewMockStorage(ctrl)
	store.EXPECT().GetBatchStore().Return(h.batches).AnyTimes()
	store.EXPECT().GetQueueBatchStateStore().Return(h.queueStates).AnyTimes()
	store.EXPECT().GetSpeculationPathSetStore().Return(h.pathSets).AnyTimes()
	store.EXPECT().GetPathBuildStore().Return(h.pathBuilds).AnyTimes()
	store.EXPECT().GetBuildStore().Return(h.builds).AnyTimes()

	pub := queuemock.NewMockPublisher(ctrl)
	pub.EXPECT().Publish(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, topic string, msg entityqueue.Message) error {
			if publishErr != nil {
				return publishErr
			}
			if topic == "log" {
				var wire sqmq.Log
				require.NoError(t, sqmq.Unmarshal(msg.Payload, &wire))
				if wire.DependencyObservation != nil {
					h.observations = append(h.observations, sqmq.BatchDependenciesFromProto(wire.DependencyObservation))
					return nil
				}
				entry, err := sqmq.UnmarshalRequestLog(msg.Payload)
				require.NoError(t, err)
				h.logs = append(h.logs, entry)
				return nil
			}
			h.published = append(h.published, topic)
			return nil
		},
	).AnyTimes()
	q := queuemock.NewMockQueue(ctrl)
	q.EXPECT().Publisher().Return(pub).AnyTimes()

	registry, err := consumer.NewTopicRegistry([]consumer.TopicConfig{
		{Key: topickey.TopicKeyBuild, Name: "build", Queue: q},
		{Key: topickey.TopicKeyLand, Name: "submitqueue-land", Queue: q},
		{Key: topickey.TopicKeyConclude, Name: "conclude", Queue: q},
		{Key: topickey.TopicKeySpeculate, Name: "speculate", Queue: q},
		{Key: topickey.TopicKeyLog, Name: "log", Queue: q},
	})
	require.NoError(t, err)

	storageFactory := orchstoragemock.NewMockFactory(ctrl)
	storageFactory.EXPECT().For(gomock.Any()).Return(store, nil).AnyTimes()

	speculatorFactory := speculatormock.NewMockFactory(ctrl)
	speculatorFactory.EXPECT().For(gomock.Any()).Return(spec, nil).AnyTimes()

	h.controller = NewController(
		zaptest.NewLogger(t).Sugar(), tally.NoopScope, storageFactory,
		speculatorFactory, registry,
		topickey.TopicKeySpeculate, "orchestrator-speculate",
	)
	return h
}

func (h *procHarness) process(t *testing.T, ctrl *gomock.Controller, batchID string) error {
	t.Helper()
	msg := entityqueue.NewMessage(batchID, batchIDPayload(t, batchID), "test-queue", nil)
	msg.Tenant = "test-queue"
	d := consumermock.NewMockDelivery(ctrl)
	d.EXPECT().Message().Return(msg).AnyTimes()
	d.EXPECT().Attempt().Return(1).AnyTimes()
	// Existing business-path tests do not provide a second complete observation;
	// unavailable source records must leave their primary behavior unchanged.
	// Expectations installed by each test take precedence over these fallbacks.
	h.batches.EXPECT().Get(gomock.Any(), gomock.Any()).Return(entity.Batch{}, storage.ErrNotFound).AnyTimes()
	h.pathSets.EXPECT().Get(gomock.Any(), gomock.Any()).Return(entity.SpeculationPathSet{}, storage.ErrNotFound).AnyTimes()
	return h.controller.Process(context.Background(), d)
}

func TestNewController(t *testing.T) {
	ctrl := gomock.NewController(t)
	h := newProcHarness(t, ctrl, nil)

	assert.Equal(t, topickey.TopicKeySpeculate, h.controller.TopicKey())
	assert.Equal(t, "orchestrator-speculate", h.controller.ConsumerGroup())
	assert.Equal(t, "speculate", h.controller.Name())

	var _ consumer.Controller = h.controller
}

func TestProcess_RejectsTenantPayloadQueueMismatch(t *testing.T) {
	ctrl := gomock.NewController(t)
	h := newProcHarness(t, ctrl, nil)
	msg := entityqueue.NewMessage("1", batchIDPayload(t, "1"), "test-queue", nil)
	msg.Tenant = "other-queue"
	d := consumermock.NewMockDelivery(ctrl)
	d.EXPECT().Message().Return(msg).AnyTimes()

	require.Error(t, h.controller.Process(context.Background(), d))
}

// A Created batch is admitted so the Speculator can act on it, and must not
// reach an outcome on the same message — nothing has been built yet.
func TestProcess_AdmitsCreatedBatch(t *testing.T) {
	ctrl := gomock.NewController(t)
	h := newProcHarness(t, ctrl, nil)
	batch := testBatch(entity.BatchStateCreated)

	h.batches.EXPECT().Get(gomock.Any(), batch.ID).Return(batch, nil)
	h.batches.EXPECT().
		Update(gomock.Any(), updateTo{id: batch.ID, state: entity.BatchStateSpeculating}, int32(1), int32(2)).
		Return(nil)
	h.listsInFlight()

	require.NoError(t, h.process(t, ctrl, batch.ID))
	assert.Empty(t, h.published, "a batch cannot land on the message that admitted it")

	// Admission is the first thing a member hears after being batched: without
	// it the request reads "batched" for the whole of speculation.
	require.Len(t, h.logs, 1)
	assert.Equal(t, "1", h.logs[0].RequestID)
	assert.Equal(t, entity.RequestStatusSpeculating, h.logs[0].Status)
	assert.Equal(t, batch.ID, h.logs[0].Metadata["batch_id"])
	assert.Equal(t, "2", h.logs[0].Metadata[dependencyobservation.AdmissionVersionMetadata])
}

// A log that cannot be published must stop admission. This branch runs only
// from Created, so a transition written before a failed publish would never be
// re-reported: the redelivery reads Speculating and skips admit entirely.
func TestProcess_AdmitReportsBeforeTransition(t *testing.T) {
	ctrl := gomock.NewController(t)
	h := newProcHarness(t, ctrl, fmt.Errorf("enqueue failed"))
	batch := testBatch(entity.BatchStateCreated)

	// No Update expectation: the transition must not be reached.
	h.batches.EXPECT().Get(gomock.Any(), batch.ID).Return(batch, nil)

	require.Error(t, h.process(t, ctrl, batch.ID))
}

// A terminal batch re-publishes to conclude so a lost publish is repaired, and
// re-plans its queue so dependents see an outcome that was recorded after the
// run which produced it had already taken its snapshot.
func TestProcess_TerminalSelfHeals(t *testing.T) {
	for _, state := range []entity.BatchState{
		entity.BatchStateSucceeded,
		entity.BatchStateFailed,
		entity.BatchStateCancelled,
	} {
		t.Run(string(state), func(t *testing.T) {
			ctrl := gomock.NewController(t)
			h := newProcHarness(t, ctrl, nil)
			batch := testBatch(state)

			h.batches.EXPECT().Get(gomock.Any(), batch.ID).Return(batch, nil)
			h.listsInFlight()

			require.NoError(t, h.process(t, ctrl, batch.ID))
			assert.Equal(t, []string{"conclude"}, h.published)
		})
	}
}

// A terminal batch re-plans its queue rather than only reconciling itself. The
// run that finalized it computed every dependent against a snapshot taken
// before the transition, so without this a dependent whose own builds have all
// finished would never learn the outcome.
func TestProcess_TerminalReplansQueue(t *testing.T) {
	ctrl := gomock.NewController(t)
	h := newProcHarness(t, ctrl, nil)
	batch := testBatch(entity.BatchStateSucceeded)

	dependent := entity.Batch{
		ID: "2", Queue: "test-queue",
		State: entity.BatchStateSpeculating, Dependencies: []string{batch.ID}, Version: 1,
	}

	h.batches.EXPECT().Get(gomock.Any(), batch.ID).Return(batch, nil)
	h.listsInFlight(dependent)
	h.batches.EXPECT().Get(gomock.Any(), batch.ID).Return(batch, nil)
	h.pathSets.EXPECT().Get(gomock.Any(), dependent.ID).
		Return(entity.SpeculationPathSet{}, storage.ErrNotFound)

	require.NoError(t, h.process(t, ctrl, batch.ID))
	assert.ElementsMatch(t, []entity.Batch{batch, dependent}, h.saw,
		"the dependent must be re-planned against the terminal outcome, which it can only be weighed against if the terminal batch comes too")
}

// A Landing batch has left the speculating set, so a message naming it is the
// only thing that will look at it again: it re-sends the dispatch to repair
// one lost after the state write.
func TestProcess_LandingSelfHeals(t *testing.T) {
	ctrl := gomock.NewController(t)
	h := newProcHarness(t, ctrl, nil)
	batch := testBatch(entity.BatchStateLanding)

	h.batches.EXPECT().Get(gomock.Any(), batch.ID).Return(batch, nil)
	h.listsInFlight()

	require.NoError(t, h.process(t, ctrl, batch.ID))
	assert.Equal(t, []string{"submitqueue-land"}, h.published)
}

func TestProcess_Errors(t *testing.T) {
	t.Run("malformed payload", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		h := newProcHarness(t, ctrl, nil)

		msg := entityqueue.NewMessage("anything", []byte("not-json"), "test-queue", nil)
		d := consumermock.NewMockDelivery(ctrl)
		d.EXPECT().Message().Return(msg).AnyTimes()
		d.EXPECT().Attempt().Return(1).AnyTimes()

		require.Error(t, h.controller.Process(context.Background(), d))
	})

	t.Run("batch read failure", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		h := newProcHarness(t, ctrl, nil)
		h.batches.EXPECT().Get(gomock.Any(), "1").
			Return(entity.Batch{}, storage.ErrNotFound)

		require.Error(t, h.process(t, ctrl, "1"))
	})

	t.Run("conclude publish failure on a terminal batch", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		h := newProcHarness(t, ctrl, assert.AnError)
		batch := testBatch(entity.BatchStateSucceeded)
		h.batches.EXPECT().Get(gomock.Any(), batch.ID).Return(batch, nil)

		require.Error(t, h.process(t, ctrl, batch.ID))
	})
}

func TestAttributed_CountsFailureWithContextQueueTag(t *testing.T) {
	tests := []struct {
		name       string
		ctx        context.Context
		counterKey string
	}{
		{
			name:       "context carries the queue",
			ctx:        metrics.WithContextTags(context.Background(), metrics.NewTag("queue", "q")),
			counterKey: "test.speculate_controller.process.attributed_failure+queue=q,subject_type=batch",
		},
		{
			name:       "context carries no tags",
			ctx:        context.Background(),
			counterKey: "test.speculate_controller.process.attributed_failure+subject_type=batch",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			scope := tally.NewTestScope("test", nil)
			c := &Controller{metricsScope: scope.SubScope("speculate_controller")}

			err := c.attributed(tt.ctx, fmt.Errorf("boom"), failure.Subject{Type: "batch", ID: "b1"})

			require.Error(t, err)
			counter, ok := scope.Snapshot().Counters()[tt.counterKey]
			require.True(t, ok, "counters: %v", scope.Snapshot().Counters())
			assert.EqualValues(t, 1, counter.Value())
		})
	}
}
