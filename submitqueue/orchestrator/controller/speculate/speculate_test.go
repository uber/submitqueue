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
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/uber-go/tally"
	"github.com/uber/submitqueue/platform/base/failure"
	entityqueue "github.com/uber/submitqueue/platform/base/messagequeue"
	"github.com/uber/submitqueue/platform/consumer"
	consumermock "github.com/uber/submitqueue/platform/consumer/mock"
	queuemock "github.com/uber/submitqueue/platform/extension/messagequeue/mock"
	"github.com/uber/submitqueue/platform/metrics"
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
			h.queueReads++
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
	requests    *storagemock.MockRequestStore
	// queueReads counts membership listings, i.e. how much the runs read.
	queueReads int
	saw        []entity.Batch
	published  []string
	// logs holds the request-log entries this run reported to batch members,
	// kept apart from published so pipeline assertions stay about the pipeline.
	logs []entity.RequestLog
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
	h.requests = storagemock.NewMockRequestStore(ctrl)

	store := orchstoragemock.NewMockStorage(ctrl)
	store.EXPECT().GetBatchStore().Return(h.batches).AnyTimes()
	store.EXPECT().GetQueueBatchStateStore().Return(h.queueStates).AnyTimes()
	store.EXPECT().GetSpeculationPathSetStore().Return(h.pathSets).AnyTimes()
	store.EXPECT().GetPathBuildStore().Return(h.pathBuilds).AnyTimes()
	store.EXPECT().GetBuildStore().Return(h.builds).AnyTimes()
	store.EXPECT().GetRequestStore().Return(h.requests).AnyTimes()

	pub := queuemock.NewMockPublisher(ctrl)
	pub.EXPECT().Publish(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, topic string, msg entityqueue.Message) error {
			if publishErr != nil {
				return publishErr
			}
			if topic == "log" {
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
	return h.processReceivedAt(t, ctrl, batchID, time.Now().UnixMilli())
}

func (h *procHarness) processReceivedAt(t *testing.T, ctrl *gomock.Controller, batchID string, receivedAtMs int64) error {
	t.Helper()
	msg := entityqueue.NewMessage(batchID, batchIDPayload(t, batchID), "test-queue", nil)
	msg.Tenant = "test-queue"
	// Only the receipt time may decide coverage; a publisher's clock can lag.
	msg.PublishedAt = 0
	d := consumermock.NewMockDelivery(ctrl)
	d.EXPECT().Message().Return(msg).AnyTimes()
	d.EXPECT().ReceivedAt().Return(receivedAtMs).AnyTimes()
	d.EXPECT().Attempt().Return(1).AnyTimes()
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

// A terminal batch re-publishes to conclude while a member is unreconciled, so
// a lost publish is repaired, and re-plans its queue so dependents see an
// outcome that was recorded after the run which produced it had already taken
// its snapshot. Once every member is terminal, conclude has nothing left to do.
func TestProcess_TerminalSelfHeals(t *testing.T) {
	tests := []struct {
		name          string
		batchState    entity.BatchState
		member        entity.Request
		memberErr     error
		wantPublished []string
		wantErr       bool
	}{
		{name: "succeeded with a member still batched", batchState: entity.BatchStateSucceeded, member: entity.Request{ID: "1", State: entity.RequestStateBatched}, wantPublished: []string{"conclude"}},
		{name: "failed with a member still batched", batchState: entity.BatchStateFailed, member: entity.Request{ID: "1", State: entity.RequestStateBatched}, wantPublished: []string{"conclude"}},
		{name: "cancelled with a member still cancelling", batchState: entity.BatchStateCancelled, member: entity.Request{ID: "1", State: entity.RequestStateCancelling}, wantPublished: []string{"conclude"}},
		{name: "missing member is left for conclude to surface", batchState: entity.BatchStateSucceeded, memberErr: storage.ErrNotFound, wantPublished: []string{"conclude"}},
		{name: "member already concluded", batchState: entity.BatchStateSucceeded, member: entity.Request{ID: "1", State: entity.RequestStateLanded}},
		{name: "member in another terminal state", batchState: entity.BatchStateSucceeded, member: entity.Request{ID: "1", State: entity.RequestStateCancelled}},
		{name: "member read failure", batchState: entity.BatchStateSucceeded, memberErr: assert.AnError, wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			h := newProcHarness(t, ctrl, nil)
			batch := testBatch(tt.batchState)

			h.batches.EXPECT().Get(gomock.Any(), batch.ID).Return(batch, nil)
			h.requests.EXPECT().Get(gomock.Any(), "1").Return(tt.member, tt.memberErr)
			h.listsInFlight()

			err := h.process(t, ctrl, batch.ID)
			if tt.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.wantPublished, h.published)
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
	h.requests.EXPECT().Get(gomock.Any(), "1").Return(entity.Request{ID: "1", State: entity.RequestStateLanded}, nil)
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
// one lost after the state write. Once sent it is not repeated, which would
// re-report the members as speculated after they were told they are landing.
func TestProcess_LandingDispatchedOnce(t *testing.T) {
	ctrl := gomock.NewController(t)
	h := newProcHarness(t, ctrl, nil)
	batch := testBatch(entity.BatchStateLanding)
	h.batches.EXPECT().Get(gomock.Any(), batch.ID).Return(batch, nil).Times(2)
	h.listsInFlight()

	require.NoError(t, h.process(t, ctrl, batch.ID))
	require.NoError(t, h.process(t, ctrl, batch.ID))
	assert.Equal(t, []string{"submitqueue-land"}, h.published)
	assert.Len(t, h.logs, 1)
}

// cancellingBatch puts a batch in flight whose user cancelled it while its only
// path was still pending, with no build ever dispatched. Writes are kept, so
// each message sees what the previous one left.
func (h *procHarness) cancellingBatch(pathSetUpdateErr error) (*entity.Batch, *entity.SpeculationPathSet) {
	batch := testBatch(entity.BatchStateCancelling)
	path := entity.SpeculationPath{Head: batch.ID}
	set := entity.SpeculationPathSet{
		Queue: batch.Queue, Head: batch.ID, Version: 1,
		Paths: []entity.SpeculationPathEntry{{ID: path.ID(), Path: path, Status: entity.SpeculationPathStatusPending, Attempt: 1}},
	}

	h.batches.EXPECT().Get(gomock.Any(), batch.ID).DoAndReturn(
		func(context.Context, string) (entity.Batch, error) { return batch, nil }).AnyTimes()
	h.batches.EXPECT().Update(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, b entity.Batch, _, newVersion int32) error {
			batch = b
			batch.Version = newVersion
			return nil
		}).AnyTimes()
	h.queueStates.EXPECT().List(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, state entity.BatchState) ([]entity.QueueBatchState, error) {
			h.queueReads++
			if state != batch.State {
				return nil, nil
			}
			return []entity.QueueBatchState{{Queue: batch.Queue, State: state, BatchID: batch.ID}}, nil
		}).AnyTimes()
	h.pathSets.EXPECT().Get(gomock.Any(), batch.ID).DoAndReturn(
		func(context.Context, string) (entity.SpeculationPathSet, error) {
			stored := set
			stored.Paths = append([]entity.SpeculationPathEntry(nil), set.Paths...)
			return stored, nil
		}).AnyTimes()
	h.pathSets.EXPECT().Update(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, updated entity.SpeculationPathSet, _, newVersion int32) error {
			if pathSetUpdateErr != nil {
				return pathSetUpdateErr
			}
			set = updated
			set.Version = newVersion
			return nil
		}).AnyTimes()
	h.pathBuilds.EXPECT().Get(gomock.Any(), gomock.Any(), gomock.Any()).Return(entity.PathBuild{}, storage.ErrNotFound).AnyTimes()
	h.requests.EXPECT().Get(gomock.Any(), "1").Return(entity.Request{ID: "1", State: entity.RequestStateCancelled}, nil).AnyTimes()
	return &batch, &set
}

// Cancelling a path that never had a build takes one run to mark it and a
// second to see it stopped, and no build exists to send a wake-up in between.
// The signals already queued are all that will finish it.
func TestProcess_QueuedSignalFinishesUndispatchedCancel(t *testing.T) {
	ctrl := gomock.NewController(t)
	h := newProcHarness(t, ctrl, nil)
	batch, set := h.cancellingBatch(nil)
	receivedAtMs := time.Now().Add(-time.Hour).UnixMilli()

	require.NoError(t, h.processReceivedAt(t, ctrl, batch.ID, receivedAtMs))
	require.Equal(t, entity.BatchStateCancelling, batch.State)

	require.NoError(t, h.processReceivedAt(t, ctrl, batch.ID, receivedAtMs))
	assert.Equal(t, entity.BatchStateCancelled, batch.State)
	assert.Equal(t, entity.SpeculationPathStatusCancelled, set.Paths[0].Status)
}

// A signal received before a run that changed nothing began reading is acked
// without another run. A run that failed, or left anything to repair, answers
// for no signal but its own.
func TestProcess_CoalescesOnlyAfterUnchangedRun(t *testing.T) {
	before := time.Now().Add(-time.Hour).UnixMilli()
	after := time.Now().Add(time.Hour).UnixMilli()
	named := testBatch(entity.BatchStateSpeculating)
	named.ID = "named"
	created := testBatch(entity.BatchStateCreated)
	created.ID = "created"

	tests := []struct {
		name             string
		arrange          func(h *procHarness)
		second           entity.Batch
		secondReceivedAt int64
		wantFirstErr     bool
		wantSecondRun    bool
	}{
		{
			name:             "received before the unchanged run read",
			arrange:          func(h *procHarness) { h.listsInFlight() },
			second:           named,
			secondReceivedAt: before,
		},
		{
			name:             "received after the unchanged run read",
			arrange:          func(h *procHarness) { h.listsInFlight() },
			second:           named,
			secondReceivedAt: after,
			wantSecondRun:    true,
		},
		{
			name: "earlier run failed",
			arrange: func(h *procHarness) {
				h.queueStates.EXPECT().List(gomock.Any(), gomock.Any()).Return(nil, assert.AnError)
				h.listsInFlight()
			},
			second:           named,
			secondReceivedAt: before,
			wantFirstErr:     true,
			wantSecondRun:    true,
		},
		{
			name: "earlier run lost a path set write",
			arrange: func(h *procHarness) {
				h.cancellingBatch(storage.ErrVersionMismatch)
			},
			second:           named,
			secondReceivedAt: before,
			wantSecondRun:    true,
		},
		{
			name: "earlier run lost an outcome write",
			arrange: func(h *procHarness) {
				unfunded := testBatch(entity.BatchStateCancelling)
				h.listsInFlight(unfunded)
				h.pathSets.EXPECT().Get(gomock.Any(), unfunded.ID).Return(entity.SpeculationPathSet{}, storage.ErrNotFound).AnyTimes()
				h.batches.EXPECT().Update(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(storage.ErrVersionMismatch).AnyTimes()
			},
			second:           named,
			secondReceivedAt: before,
			wantSecondRun:    true,
		},
		{
			name: "earlier run failed to admit a batch",
			arrange: func(h *procHarness) {
				h.listsInFlight(created)
				h.pathSets.EXPECT().Get(gomock.Any(), created.ID).Return(entity.SpeculationPathSet{}, storage.ErrNotFound).AnyTimes()
				h.batches.EXPECT().Update(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(assert.AnError).AnyTimes()
			},
			second:           named,
			secondReceivedAt: before,
			wantSecondRun:    true,
		},
		{
			name: "second batch still needs admitting",
			arrange: func(h *procHarness) {
				h.listsInFlight()
				h.batches.EXPECT().Get(gomock.Any(), created.ID).Return(created, nil)
				h.batches.EXPECT().
					Update(gomock.Any(), updateTo{id: created.ID, state: entity.BatchStateSpeculating}, int32(1), int32(2)).
					Return(nil)
			},
			second:           created,
			secondReceivedAt: before,
			wantSecondRun:    true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			h := newProcHarness(t, ctrl, nil)
			h.batches.EXPECT().Get(gomock.Any(), named.ID).Return(named, nil).AnyTimes()
			tt.arrange(h)

			err := h.processReceivedAt(t, ctrl, named.ID, before)
			require.Equal(t, tt.wantFirstErr, err != nil)
			readsBefore := h.queueReads

			require.NoError(t, h.processReceivedAt(t, ctrl, tt.second.ID, tt.secondReceivedAt))
			assert.Equal(t, tt.wantSecondRun, h.queueReads > readsBefore)
		})
	}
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
		h.requests.EXPECT().Get(gomock.Any(), "1").Return(entity.Request{ID: "1", State: entity.RequestStateBatched}, nil)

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
