// Copyright (c) 2026 Uber Technologies, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package speculate

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/uber-go/tally"
	entityqueue "github.com/uber/submitqueue/platform/base/messagequeue"
	"github.com/uber/submitqueue/platform/consumer"
	consumermock "github.com/uber/submitqueue/platform/consumer/mock"
	queuemock "github.com/uber/submitqueue/platform/extension/messagequeue/mock"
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

// observationHarness runs the real Process/run paths over conditional snapshot
// stores and a deduplicating bus. It never supplies an orchestrator RequestStore.
type observationHarness struct {
	controller      *Controller
	store           *orchstoragemock.MockStorage
	ctrl            *gomock.Controller
	batches         map[string]entity.Batch
	paths           map[string]entity.SpeculationPathSet
	order           []string
	logs            []entity.RequestLog
	attempts        []entity.BatchDependencies
	attemptMessages []entityqueue.Message
	queued          []entityqueue.Message
	batchReads      atomic.Int32
	pathReads       atomic.Int32
	writes          int
	failNext        bool
	failHead        string
	acceptThenError bool
	loseAdmit       bool
	onRead          func(context.Context, string)
}

func newObservationHarness(t *testing.T) *observationHarness {
	t.Helper()
	ctrl := gomock.NewController(t)
	h := &observationHarness{ctrl: ctrl, batches: map[string]entity.Batch{}, paths: map[string]entity.SpeculationPathSet{}}
	batches := storagemock.NewMockBatchStore(ctrl)
	batches.EXPECT().Get(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, key string) (entity.Batch, error) {
		h.batchReads.Add(1)
		if h.onRead != nil {
			h.onRead(ctx, key)
		}
		value, exists := h.batches[key]
		if !exists {
			return value, storage.ErrNotFound
		}
		value.Contains, value.Dependencies = slices.Clone(value.Contains), slices.Clone(value.Dependencies)
		return value, nil
	}).AnyTimes()
	batches.EXPECT().Update(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, value entity.Batch, old, next int32) error {
			if h.loseAdmit {
				current := h.batches[value.ID]
				current.State, current.Version = entity.BatchStateCancelling, next
				h.batches[value.ID] = current
				h.loseAdmit = false
				return storage.ErrVersionMismatch
			}
			if h.batches[value.ID].Version != old {
				return storage.ErrVersionMismatch
			}
			require.Equal(t, old+1, next)
			value.Version = next
			h.batches[value.ID] = value
			h.writes++
			return nil
		}).AnyTimes()
	paths := storagemock.NewMockSpeculationPathSetStore(ctrl)
	paths.EXPECT().Get(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, key string) (entity.SpeculationPathSet, error) {
		h.pathReads.Add(1)
		value, exists := h.paths[key]
		if !exists {
			return value, storage.ErrNotFound
		}
		value.Paths = slices.Clone(value.Paths)
		return value, nil
	}).AnyTimes()
	memberships := storagemock.NewMockQueueBatchStateStore(ctrl)
	memberships.EXPECT().List(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, state entity.BatchState) ([]entity.QueueBatchState, error) {
		var values []entity.QueueBatchState
		for _, key := range h.order {
			batch := h.batches[key]
			if batch.State == state {
				values = append(values, entity.QueueBatchState{Queue: "q", BatchID: key, State: state})
			}
		}
		return values, nil
	}).AnyTimes()
	memberships.EXPECT().Put(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	memberships.EXPECT().Delete(gomock.Any(), gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	h.store = orchstoragemock.NewMockStorage(ctrl)
	h.store.EXPECT().GetBatchStore().Return(batches).AnyTimes()
	h.store.EXPECT().GetSpeculationPathSetStore().Return(paths).AnyTimes()
	h.store.EXPECT().GetQueueBatchStateStore().Return(memberships).AnyTimes()
	stores := orchstoragemock.NewMockFactory(ctrl)
	stores.EXPECT().For(gomock.Any()).Return(h.store, nil).AnyTimes()
	speculator := speculatormock.NewMockSpeculator(ctrl)
	speculator.EXPECT().Speculate(gomock.Any(), gomock.Any(), gomock.Any()).Return(nil, nil).AnyTimes()
	speculators := speculatormock.NewMockFactory(ctrl)
	speculators.EXPECT().For(gomock.Any()).Return(speculator, nil).AnyTimes()
	seen := map[string]bool{}
	publisher := queuemock.NewMockPublisher(ctrl)
	publisher.EXPECT().Publish(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(ctx context.Context, topic string, msg entityqueue.Message) error {
			var publicationError error
			_, deadline := ctx.Deadline()
			assert.False(t, deadline, "a background delivery acquires no feature-specific timeout")
			if topic == "log" {
				var wire sqmq.Log
				require.NoError(t, sqmq.Unmarshal(msg.Payload, &wire))
				if wire.DependencyObservation != nil {
					h.attempts = append(h.attempts, sqmq.BatchDependenciesFromProto(wire.DependencyObservation))
					h.attemptMessages = append(h.attemptMessages, msg.Copy())
					if h.failNext && (h.failHead == "" || h.failHead == wire.DependencyObservation.BatchId) {
						h.failNext = false
						publicationError = errors.New("shared log bus temporarily unavailable")
						if !h.acceptThenError {
							return publicationError
						}
					}
				} else {
					h.logs = append(h.logs, sqmq.LogToEntity(&wire))
					if wire.Status == string(entity.RequestStatusSpeculating) {
						head := h.batches[wire.Metadata["batch_id"]]
						assert.Equal(t, entity.BatchStateCreated, head.State, "admission remains publish-before-CAS")
					}
				}
			}
			if !seen[topic+"/"+msg.PartitionKey+"/"+msg.ID] {
				h.queued = append(h.queued, msg)
				seen[topic+"/"+msg.PartitionKey+"/"+msg.ID] = true
			}
			return publicationError
		}).AnyTimes()
	queue := queuemock.NewMockQueue(ctrl)
	queue.EXPECT().Publisher().Return(publisher).AnyTimes()
	var topics []consumer.TopicConfig
	for _, key := range []consumer.TopicKey{topickey.TopicKeyLog, topickey.TopicKeyBuild, topickey.TopicKeyLand, topickey.TopicKeyConclude, topickey.TopicKeySpeculate} {
		topics = append(topics, consumer.TopicConfig{Key: key, Name: key.String(), Queue: queue})
	}
	registry, err := consumer.NewTopicRegistry(topics)
	require.NoError(t, err)
	h.controller = NewController(zaptest.NewLogger(t).Sugar(), tally.NoopScope, stores, speculators, registry, topickey.TopicKeySpeculate, "test")
	return h
}

func (h *observationHarness) process(t *testing.T, key string) error {
	t.Helper()
	return h.processBatchWithMessageID(t, key, "cause-"+key)
}

func (h *observationHarness) processBatchWithMessageID(t *testing.T, key, cause string) error {
	t.Helper()
	payload, err := sqmq.MarshalID(topickey.TopicKeySpeculate, key, "q")
	require.NoError(t, err)
	delivery := consumermock.NewMockDelivery(h.ctrl)
	message := entityqueue.NewMessage(cause, payload, "q", nil)
	message.Tenant = "q"
	delivery.EXPECT().Message().Return(message).AnyTimes()
	delivery.EXPECT().Attempt().Return(1).AnyTimes()
	return h.controller.Process(context.Background(), delivery)
}

func (h *observationHarness) waitingHead() {
	h.batches["100"] = entity.Batch{ID: "100", Queue: "q", State: entity.BatchStateSpeculating, Version: 3,
		Contains: []string{"9001", "9002", "9003"}, Dependencies: []string{"99"}}
	h.batches["99"] = entity.Batch{ID: "99", Queue: "q", State: entity.BatchStateLanding, Version: 2, Contains: []string{"9000"}}
	path := entity.SpeculationPath{Head: "100", Dependencies: []entity.PathDependency{{Batch: "99", Assumption: entity.DependencyAssumptionSucceeds}}}
	h.paths["100"] = entity.SpeculationPathSet{Queue: "q", Head: "100", Version: 7, Paths: []entity.SpeculationPathEntry{
		{ID: path.ID(), Path: path, Status: entity.SpeculationPathStatusPassed, Attempt: 1},
	}}
	h.order = []string{"100"}
}

func TestProcess_ObservationFailureAfterAdmissionReentersTerminalTrigger(t *testing.T) {
	h := newObservationHarness(t)
	h.batches["100"] = entity.Batch{ID: "100", Queue: "q", State: entity.BatchStateCreated, Version: 2, Contains: []string{"9001", "9002", "9003"}}
	h.paths["100"] = entity.SpeculationPathSet{Queue: "q", Head: "100", Version: 1}
	h.order, h.failNext = []string{"100"}, true
	require.Error(t, h.process(t, "100"))
	require.Equal(t, 1, h.writes, "the admission really committed before the failed observation publish")
	require.Len(t, h.logs, 3, "existing admission fanout covers the full parent cohort")
	for _, entry := range h.logs {
		assert.Equal(t, "3", entry.Metadata[dependencyobservation.AdmissionVersionMetadata])
	}
	winner := h.batches["100"]
	winner.State, winner.Version = entity.BatchStateSucceeded, 4
	h.batches["100"], h.order = winner, nil
	require.NoError(t, h.process(t, "100"))
	require.Len(t, h.attempts, 2)
	assert.Equal(t, entity.BatchStateSucceeded, h.attempts[1].HeadState)
	assert.Equal(t, entity.DependencyObservationNotReported, h.attempts[1].State)
	assert.Equal(t, int32(4), h.attempts[1].HeadVersion)
	assert.Equal(t, winner, h.batches["100"])
	assert.Equal(t, 1, h.writes, "terminal re-entry must not rewrite the winner")
}

func TestProcess_ObservationRetryRecollectsLandingInsteadOfOldWait(t *testing.T) {
	h := newObservationHarness(t)
	h.waitingHead()
	h.failNext = true
	require.Error(t, h.process(t, "100"))
	require.Len(t, h.attempts, 1)
	assert.Equal(t, entity.DependencyObservationWaiting, h.attempts[0].State)
	winner := h.batches["100"]
	winner.State, winner.Version = entity.BatchStateLanding, 4
	h.batches["100"] = winner
	require.NoError(t, h.process(t, "100"))
	require.Len(t, h.attempts, 2)
	assert.Equal(t, entity.BatchStateLanding, h.attempts[1].HeadState)
	assert.Equal(t, entity.DependencyObservationNotReported, h.attempts[1].State)
	assert.Empty(t, h.attempts[1].Dependencies)
	assert.Equal(t, winner, h.batches["100"])
	assert.Zero(t, h.writes)
}

func TestProcess_ObservationTotalBoundAndSharedParentCohort(t *testing.T) {
	h := newObservationHarness(t)
	for index := range 16 {
		key := fmt.Sprint(index + 1)
		h.batches[key] = entity.Batch{ID: key, Queue: "q", State: entity.BatchStateSucceeded, Version: 2}
	}
	for index := range 8 {
		key := fmt.Sprint(index + 100)
		head := entity.Batch{ID: key, Queue: "q", State: entity.BatchStateLanding, Version: 3}
		for member := range 32 {
			head.Contains = append(head.Contains, fmt.Sprint(10000+index*100+member))
		}
		for dependency := range 16 {
			head.Dependencies = append(head.Dependencies, fmt.Sprint(dependency+1))
		}
		h.batches[key] = head
		h.paths[key] = entity.SpeculationPathSet{Queue: "q", Head: key, Version: 1}
	}
	h.order = []string{"101", "102", "103", "100", "104", "105", "106", "107"}
	require.NoError(t, h.process(t, "100"))
	require.Len(t, h.attempts, 4)
	var heads []string
	for _, observation := range h.attempts {
		heads = append(heads, observation.BatchID)
		require.NoError(t, dependencyobservation.Validate(observation))
		assert.Len(t, h.batches[observation.BatchID].Contains, 32, "no first-N parent cutoff")
	}
	assert.Equal(t, []string{"100", "101", "102", "103"}, heads)
	// Existing Process/read does 1 trigger + 8 heads + 16 shared dependencies +
	// 8 path sets = 33 reads. The new tail performs exactly its 144-read maximum.
	assert.EqualValues(t, 33+144, h.batchReads.Load()+h.pathReads.Load())
}

func TestCollectBatchDependencies_FencesIndependentDependencyChange(t *testing.T) {
	h := newObservationHarness(t)
	h.waitingHead()
	reads := 0
	h.onRead = func(ctx context.Context, key string) {
		_, deadline := ctx.Deadline()
		assert.False(t, deadline)
		if key == "99" {
			reads++
			if reads == 2 {
				value := h.batches[key]
				value.Version++
				value.State = entity.BatchStateSucceeded
				h.batches[key] = value
			}
		}
	}
	_, _, err := collectBatchDependencies(context.Background(), h.store, "q", "100")
	require.Error(t, err)
	assert.Zero(t, h.writes)
}

func TestProcess_ObservationAcceptedThenErrorPreservesOriginalQueuedEvidence(t *testing.T) {
	for _, state := range []entity.BatchState{entity.BatchStateSpeculating, entity.BatchStateSucceeded} {
		t.Run(string(state), func(t *testing.T) {
			h := newObservationHarness(t)
			h.waitingHead()
			if state == entity.BatchStateSucceeded {
				value := h.batches["100"]
				value.State, value.Version = state, 4
				h.batches["100"], h.order = value, nil
			}
			winner := h.batches["100"]
			h.failNext, h.acceptThenError = true, true
			require.Error(t, h.process(t, "100"))
			require.Len(t, h.attemptMessages, 1)
			first := h.attemptMessages[0].Copy()
			var firstEnvelope sqmq.Log
			require.NoError(t, sqmq.Unmarshal(first.Payload, &firstEnvelope))
			firstAsOf := firstEnvelope.DependencyObservation.ObservedAtMs
			require.NoError(t, h.process(t, "100"))
			require.Len(t, h.attemptMessages, 2)
			assert.Equal(t, first.ID, h.attemptMessages[1].ID, "collection time must not change the same cause/facts occurrence")

			var queuedObservations []entityqueue.Message
			for _, message := range h.queued {
				var envelope sqmq.Log
				require.NoError(t, sqmq.Unmarshal(message.Payload, &envelope))
				if envelope.DependencyObservation != nil {
					queuedObservations = append(queuedObservations, message)
					assert.Empty(t, envelope.Metadata, "private evidence is not public history metadata")
					assert.Equal(t, firstAsOf, envelope.DependencyObservation.ObservedAtMs)
				}
			}
			require.Len(t, queuedObservations, 1, "accepted-but-error retry must dedupe, not enqueue another observation")
			assert.Equal(t, first.Payload, queuedObservations[0].Payload, "the queue keeps the first bytes and as-of time")
			assert.Equal(t, first.PublishedAt, queuedObservations[0].PublishedAt)
			assert.Equal(t, winner, h.batches["100"])
			assert.Zero(t, h.writes, "re-entry cannot rewrite a current or terminal batch winner")
		})
	}
}

func TestProcess_LostAdmissionCASDoesNotCertifySameVersionCancellation(t *testing.T) {
	h := newObservationHarness(t)
	h.batches["100"] = entity.Batch{ID: "100", Queue: "q", State: entity.BatchStateCreated, Version: 2, Contains: []string{"9001", "9002"}}
	h.paths["100"] = entity.SpeculationPathSet{Queue: "q", Head: "100", Version: 1}
	h.loseAdmit = true
	require.ErrorIs(t, h.process(t, "100"), storage.ErrVersionMismatch)
	require.Empty(t, h.attempts)
	require.Len(t, h.logs, 2)
	assert.Equal(t, "3", h.logs[0].Metadata[dependencyobservation.AdmissionVersionMetadata])
	observation, _, err := collectBatchDependencies(context.Background(), h.store, "q", "100")
	require.NoError(t, err)
	assert.Equal(t, int32(3), observation.HeadVersion, "numeric version matches the losing announcement")
	assert.Equal(t, entity.BatchStateCancelling, observation.HeadState, "the legal state match rejects it")
	assert.Equal(t, entity.DependencyObservationNotReported, observation.State)
}

func TestProcess_FailedPassiveObservationMayNotBeReselected(t *testing.T) {
	for _, retired := range []bool{false, true} {
		t.Run(fmt.Sprintf("retired=%v", retired), func(t *testing.T) {
			h := newObservationHarness(t)
			for index := range 5 {
				key := fmt.Sprint(100 + index)
				h.batches[key] = entity.Batch{ID: key, Queue: "q", State: entity.BatchStateLanding, Version: 3, Contains: []string{fmt.Sprint(9000 + index)}}
				h.paths[key] = entity.SpeculationPathSet{Queue: "q", Head: key, Version: 1}
			}
			h.order = []string{"101", "102", "103", "104", "100"}
			h.failNext, h.failHead = true, "101"
			require.Error(t, h.process(t, "100"))
			require.Len(t, h.attempts, 2)
			assert.Equal(t, "101", h.attempts[1].BatchID)
			// A new snapshot can put a still-active passive head outside the
			// bounded prefix. Or it can have retired, with a pre-transition
			// self-signal already consumed. Neither implies another clear.
			h.order = []string{"102", "103", "104", "101", "100"}
			if retired {
				value := h.batches["101"]
				value.State, value.Version = entity.BatchStateSucceeded, 4
				h.batches["101"] = value
				h.order = []string{"102", "103", "104", "100"}
			}
			h.attempts = nil
			require.NoError(t, h.process(t, "100"))
			var retried []string
			for _, observation := range h.attempts {
				retried = append(retried, observation.BatchID)
			}
			assert.Equal(t, []string{"100", "102", "103", "104"}, retried)
			assert.NotContains(t, retried, "101", "normal bus retries are not a passive refresh guarantee")
		})
	}
}

func TestProcess_LongCauseKeepsObservationIDBoundedAndOccurrenceStable(t *testing.T) {
	h := newObservationHarness(t)
	h.waitingHead()
	const headID = "9223372036854775807"
	head := h.batches["100"]
	delete(h.batches, "100")
	head.ID = headID
	h.batches[headID] = head
	set := h.paths["100"]
	delete(h.paths, "100")
	set.Head = headID
	for index := range set.Paths {
		set.Paths[index].Path.Head = headID
		set.Paths[index].ID = set.Paths[index].Path.ID()
	}
	h.paths[headID], h.order = set, []string{headID}
	cause := strings.Repeat("x", 255)
	h.failNext, h.acceptThenError = true, true
	require.Error(t, h.processBatchWithMessageID(t, headID, cause))
	require.Len(t, h.attemptMessages, 1)
	first := h.attemptMessages[0].Copy()
	assert.LessOrEqual(t, len(first.ID), 255, "the valid delivery cause must fit in the shipped queue's ID column after derivation")
	require.NoError(t, h.processBatchWithMessageID(t, headID, cause))
	require.Len(t, h.attemptMessages, 2)
	assert.Equal(t, first.ID, h.attemptMessages[1].ID)
	var queued []entityqueue.Message
	for _, message := range h.queued {
		var envelope sqmq.Log
		require.NoError(t, sqmq.Unmarshal(message.Payload, &envelope))
		if envelope.DependencyObservation != nil {
			queued = append(queued, message)
			assert.Equal(t, headID, envelope.DependencyObservation.BatchId, "the domain identifier stays literal")
		}
	}
	require.Len(t, queued, 1)
	assert.Equal(t, first.Payload, queued[0].Payload, "the first queued source as-of bytes remain unchanged")
	assert.Equal(t, first.PublishedAt, queued[0].PublishedAt)
	require.NoError(t, h.processBatchWithMessageID(t, headID, strings.Repeat("y", 255)))
	require.Len(t, h.attemptMessages, 3)
	assert.NotEqual(t, first.ID, h.attemptMessages[2].ID, "a different natural cause may carry a fresh collection")
	assert.LessOrEqual(t, len(h.attemptMessages[2].ID), 255)
	assert.Equal(t, head, h.batches[headID])
	assert.Zero(t, h.writes)
}
