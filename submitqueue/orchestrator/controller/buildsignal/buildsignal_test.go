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

package buildsignal

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/uber-go/tally"
	basehook "github.com/uber/submitqueue/api/base/hook"
	"github.com/uber/submitqueue/platform/base/change"
	entityqueue "github.com/uber/submitqueue/platform/base/messagequeue"
	platformbuildkite "github.com/uber/submitqueue/platform/buildkite"
	"github.com/uber/submitqueue/platform/consumer"
	consumermock "github.com/uber/submitqueue/platform/consumer/mock"
	queuemock "github.com/uber/submitqueue/platform/extension/messagequeue/mock"
	phttp "github.com/uber/submitqueue/platform/http"
	"github.com/uber/submitqueue/submitqueue/core/hookevent"
	sqmq "github.com/uber/submitqueue/submitqueue/core/messagequeue"
	"github.com/uber/submitqueue/submitqueue/core/topickey"
	"github.com/uber/submitqueue/submitqueue/entity"
	"github.com/uber/submitqueue/submitqueue/extension/buildrunner"
	buildkitebuildrunner "github.com/uber/submitqueue/submitqueue/extension/buildrunner/buildkite"
	buildrunnermock "github.com/uber/submitqueue/submitqueue/extension/buildrunner/mock"
	storage "github.com/uber/submitqueue/submitqueue/extension/storage"
	storagemock "github.com/uber/submitqueue/submitqueue/extension/storage/mock"
	orchstoragemock "github.com/uber/submitqueue/submitqueue/orchestrator/extension/storage/mock"
	"go.uber.org/mock/gomock"
	"go.uber.org/zap/zaptest"
)

const (
	testPathID  = "path-abc"
	testAttempt = 2
	testBuildID = "build-7"
	testBatchID = "test-queue/batch/head"
)

// testHarness wires a Controller against mock queues for two topic keys
// (buildsignal and speculate) so individual tests can assert which Publish
// happens. Nothing may publish to buildsignal — the poll continuation is a
// hold on the delivery — so the signal publisher carries no expectations and
// any publish to it fails the test.
type testHarness struct {
	controller   *Controller
	br           *buildrunnermock.MockBuildRunner
	builds       *storagemock.MockBuildStore
	batchStore   *storagemock.MockBatchStore
	pathSets     *storagemock.MockSpeculationPathSetStore
	pathBuilds   *storagemock.MockPathBuildStore
	signalPub    *queuemock.MockPublisher
	speculatePub *queuemock.MockPublisher
	store        *orchstoragemock.MockStorage
	// topics are the registry's topics, so a test can add the hook topic.
	topics []consumer.TopicConfig
	// logs holds the request-log entries this poll reported to the members of
	// the batch the build verifies.
	logs []entity.RequestLog
	// logMessageIDs name logical occurrences across failed writes and replay.
	logMessageIDs []string
}

// testRequestID is the one member of the batch under test, so the request-log
// fan-out has somebody to report to.
const testRequestID = "1"

func newTestHarness(t *testing.T, ctrl *gomock.Controller, batchState entity.BatchState) *testHarness {
	h := &testHarness{}

	br := buildrunnermock.NewMockBuildRunner(ctrl)
	brFactory := buildrunnermock.NewMockFactory(ctrl)
	brFactory.EXPECT().For(gomock.Any()).Return(br, nil).AnyTimes()

	signalPub := queuemock.NewMockPublisher(ctrl)
	signalQ := queuemock.NewMockQueue(ctrl)
	signalQ.EXPECT().Publisher().Return(signalPub).AnyTimes()

	speculatePub := queuemock.NewMockPublisher(ctrl)
	speculateQ := queuemock.NewMockQueue(ctrl)
	speculateQ.EXPECT().Publisher().Return(speculatePub).AnyTimes()

	logPub := queuemock.NewMockPublisher(ctrl)
	logPub.EXPECT().Publish(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, _ string, msg entityqueue.Message) error {
			entry, err := sqmq.UnmarshalRequestLog(msg.Payload)
			require.NoError(t, err)
			h.logs = append(h.logs, entry)
			h.logMessageIDs = append(h.logMessageIDs, msg.ID)
			return nil
		},
	).AnyTimes()
	logQ := queuemock.NewMockQueue(ctrl)
	logQ.EXPECT().Publisher().Return(logPub).AnyTimes()

	h.topics = []consumer.TopicConfig{
		{Key: topickey.TopicKeyBuildSignal, Name: "buildsignal", Queue: signalQ},
		{Key: topickey.TopicKeySpeculate, Name: "speculate", Queue: speculateQ},
		{Key: topickey.TopicKeyLog, Name: "log", Queue: logQ},
	}
	registry, err := consumer.NewTopicRegistry(h.topics)
	require.NoError(t, err)

	builds := storagemock.NewMockBuildStore(ctrl)
	batchStore := storagemock.NewMockBatchStore(ctrl)
	batchStore.EXPECT().Get(gomock.Any(), testBatchID).Return(entity.Batch{
		ID: testBatchID, Queue: "test-queue", Contains: []string{testRequestID},
		State: batchState, Version: 1,
	}, nil).AnyTimes()

	// The path set and link stores are wired read-only: their getters answer,
	// but no write expectation exists, so any Create/Update from this
	// controller fails the test.
	pathSets := storagemock.NewMockSpeculationPathSetStore(ctrl)
	pathBuilds := storagemock.NewMockPathBuildStore(ctrl)

	store := orchstoragemock.NewMockStorage(ctrl)
	store.EXPECT().GetBuildStore().Return(builds).AnyTimes()
	store.EXPECT().GetBatchStore().Return(batchStore).AnyTimes()
	store.EXPECT().GetSpeculationPathSetStore().Return(pathSets).AnyTimes()
	store.EXPECT().GetPathBuildStore().Return(pathBuilds).AnyTimes()

	storageFactory := orchstoragemock.NewMockFactory(ctrl)
	storageFactory.EXPECT().For(gomock.Any()).Return(store, nil).AnyTimes()

	c := NewController(
		zaptest.NewLogger(t).Sugar(),
		tally.NoopScope,
		storageFactory,
		brFactory,
		registry,
		topickey.TopicKeyBuildSignal,
		"orchestrator-buildsignal",
	)
	// Populated rather than replaced: the log publisher above closes over h.
	h.controller = c
	h.br = br
	h.builds = builds
	h.batchStore = batchStore
	h.pathSets = pathSets
	h.pathBuilds = pathBuilds
	h.signalPub = signalPub
	h.speculatePub = speculatePub
	h.store = store
	return h
}

// withHooks registers the hook topic, which turns on build announcements, and
// returns the events announced. The batch's one request has one change.
func (h *testHarness) withHooks(t *testing.T, ctrl *gomock.Controller, publishErr error) *[]*basehook.HookEvent {
	t.Helper()
	hookPub := queuemock.NewMockPublisher(ctrl)
	hookQ := queuemock.NewMockQueue(ctrl)
	hookQ.EXPECT().Publisher().Return(hookPub).AnyTimes()
	registry, err := consumer.NewTopicRegistry(append(h.topics, consumer.TopicConfig{Key: basehook.TopicKeyHook, Name: "hook", Queue: hookQ}))
	require.NoError(t, err)
	h.controller.registry = registry

	requests := storagemock.NewMockRequestStore(ctrl)
	requests.EXPECT().Get(gomock.Any(), testRequestID).
		Return(entity.Request{ID: testRequestID, Change: change.Change{URIs: []string{"github://github.com/o/r/pull/1/abc"}}}, nil).AnyTimes()
	requests.EXPECT().Get(gomock.Any(), testBaseRequestID).
		Return(entity.Request{ID: testBaseRequestID, Change: change.Change{URIs: []string{"github://github.com/o/r/pull/0/def"}}}, nil).AnyTimes()
	h.store.EXPECT().GetRequestStore().Return(requests).AnyTimes()

	var events []*basehook.HookEvent
	hookPub.EXPECT().Publish(gomock.Any(), "hook", gomock.Any()).
		DoAndReturn(func(_ context.Context, _ string, msg entityqueue.Message) error {
			if publishErr != nil {
				return publishErr
			}
			event := &basehook.HookEvent{}
			require.NoError(t, basehook.Unmarshal(msg.Payload, event))
			assert.Equal(t, testBuildID, msg.PartitionKey, "a build's events partition on the build so they keep their order")
			events = append(events, event)
			return nil
		}).AnyTimes()
	return &events
}

// wanted wires the kill-list reads to say the build is still wanted: its entry
// is live on the build's own attempt, and the attempt's link names this build.
// testBaseRequestID is the one member of testBaseBatchID, a batch a path can
// assume lands under the batch under test.
const (
	testBaseBatchID   = "base-batch"
	testBaseRequestID = "base-request"
)

func (h *testHarness) wanted() {
	h.pathSets.EXPECT().Get(gomock.Any(), testBatchID).Return(entity.SpeculationPathSet{
		Head: testBatchID,
		Paths: []entity.SpeculationPathEntry{
			{ID: testPathID, Status: entity.SpeculationPathStatusBuilding, Attempt: testAttempt},
		},
	}, nil).AnyTimes()
	h.pathBuilds.EXPECT().Get(gomock.Any(), testPathID, testAttempt).Return(entity.PathBuild{
		PathID: testPathID, Attempt: testAttempt, BuildID: testBuildID,
	}, nil).AnyTimes()
}

// delivery builds a delivery whose payload is the attempt's key, matching the
// on-queue contract: only the identifier travels, and the consumer loads the
// execution record — including the build ID — from storage. The concrete mock
// is returned so tests can expect a Hold for the next poll.
func delivery(t *testing.T, ctrl *gomock.Controller) *consumermock.MockDelivery {
	t.Helper()
	payload, err := sqmq.MarshalID(sqmq.TopicKeyBuildSignal, testBuildID, "test-queue")
	require.NoError(t, err)
	msg := entityqueue.NewMessage(testBuildID, payload, testBuildID, nil)
	msg.Tenant = "test-queue"
	d := consumermock.NewMockDelivery(ctrl)
	d.EXPECT().Message().Return(msg).AnyTimes()
	d.EXPECT().Attempt().Return(1).AnyTimes()
	return d
}

// testBuild returns the build under test, in the given status.
func testBuild(status entity.BuildStatus) entity.Build {
	return entity.Build{
		ID:      testBuildID,
		BatchID: testBatchID,
		PathID:  testPathID,
		Attempt: testAttempt,
		Status:  status,
	}
}

func TestController_Identity(t *testing.T) {
	ctrl := gomock.NewController(t)
	h := newTestHarness(t, ctrl, entity.BatchStateSpeculating)

	assert.Equal(t, "buildsignal", h.controller.Name())
	assert.Equal(t, topickey.TopicKeyBuildSignal, h.controller.TopicKey())
	assert.Equal(t, "orchestrator-buildsignal", h.controller.ConsumerGroup())

	var _ consumer.Controller = h.controller
}

func TestProcess_RejectsTenantPayloadQueueMismatch(t *testing.T) {
	ctrl := gomock.NewController(t)
	h := newTestHarness(t, ctrl, entity.BatchStateSpeculating)
	payload, err := sqmq.MarshalID(sqmq.TopicKeyBuildSignal, testBuildID, "test-queue")
	require.NoError(t, err)
	msg := entityqueue.NewMessage(testBuildID, payload, testBuildID, nil)
	msg.Tenant = "other-queue"
	d := consumermock.NewMockDelivery(ctrl)
	d.EXPECT().Message().Return(msg).AnyTimes()

	require.Error(t, h.controller.Process(context.Background(), d))
}

// The poll loop records status on the build and wakes the run. It must never
// write the path set — that is the speculate run's state, and it is read here
// only as the kill list.
func TestProcess_RecordsStatusAndNeverWritesThePathSet(t *testing.T) {
	tests := []struct {
		name   string
		status entity.BuildStatus
	}{
		{"succeeded", entity.BuildStatusSucceeded},
		{"failed", entity.BuildStatusFailed},
		{"cancelled", entity.BuildStatusCancelled},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			h := newTestHarness(t, ctrl, entity.BatchStateSpeculating)

			h.builds.EXPECT().Get(gomock.Any(), testBuildID).Return(testBuild(entity.BuildStatusRunning), nil)
			h.br.EXPECT().Status(gomock.Any(), entity.BuildID{ID: testBuildID, Queue: "test-queue"}).Return(tt.status, nil, nil)
			h.builds.EXPECT().Update(gomock.Any(), testBuild(tt.status)).Return(nil)

			h.speculatePub.EXPECT().Publish(gomock.Any(), "speculate", gomock.Any()).Return(nil)
			// Terminal: no reschedule, no Cancel, and not even a kill-list read
			// — a finished build has nothing left to stop. Any path-set write
			// fails the test (none is expected on the mock).

			require.NoError(t, h.controller.Process(context.Background(), delivery(t, ctrl)))
		})
	}
}

// The wake-up this poll sends speculate is named for the status it observed.
//
// Every poll publishes, but only a status change carries news, and the queue
// deduplicates on (topic, partition key, message ID) against rows it has not
// collected yet — so polls that saw nothing new collapse into the wake-up
// already sent, while each transition gets one of its own. Naming only the
// build would collapse the terminal wake-up into the first poll's and strand
// the batch; naming nothing stable would wake speculate on every tick of a
// build that has not moved.
func TestProcess_SpeculateWakeUpIsNamedForTheObservedStatus(t *testing.T) {
	poll := func(t *testing.T, from, to entity.BuildStatus) string {
		t.Helper()
		ctrl := gomock.NewController(t)
		h := newTestHarness(t, ctrl, entity.BatchStateSpeculating)
		h.wanted()

		h.builds.EXPECT().Get(gomock.Any(), testBuildID).Return(testBuild(from), nil)
		h.br.EXPECT().Status(gomock.Any(), gomock.Any()).Return(to, nil, nil)
		h.builds.EXPECT().Update(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()

		var id string
		h.speculatePub.EXPECT().Publish(gomock.Any(), "speculate", gomock.Any()).DoAndReturn(
			func(_ context.Context, _ string, msg entityqueue.Message) error {
				id = msg.ID
				assert.Equal(t, "test-queue", msg.Tenant)
				return nil
			},
		)
		d := delivery(t, ctrl)
		d.EXPECT().Hold(gomock.Any()).AnyTimes()

		require.NoError(t, h.controller.Process(context.Background(), d))
		return id
	}

	running := poll(t, entity.BuildStatusRunning, entity.BuildStatusRunning)
	assert.Equal(t, running, poll(t, entity.BuildStatusRunning, entity.BuildStatusRunning),
		"two polls that observed the same status carry the same news")
	assert.NotEqual(t, running, poll(t, entity.BuildStatusRunning, entity.BuildStatusSucceeded),
		"the terminal wake-up must not be swallowed by an earlier poll's")
	assert.NotEqual(t, testBatchID, running, "the batch announcement already holds the bare ID")
}

// While a build is in flight the loop holds the delivery for the poll delay,
// so the same message — and the same build partition — carries every poll.
func TestProcess_NonTerminalHoldsForNextPoll(t *testing.T) {
	ctrl := gomock.NewController(t)
	h := newTestHarness(t, ctrl, entity.BatchStateSpeculating)
	h.wanted()

	h.builds.EXPECT().Get(gomock.Any(), testBuildID).Return(testBuild(entity.BuildStatusAccepted), nil)
	h.br.EXPECT().Status(gomock.Any(), gomock.Any()).Return(entity.BuildStatusRunning, nil, nil)
	h.builds.EXPECT().Update(gomock.Any(), testBuild(entity.BuildStatusRunning)).Return(nil)

	h.speculatePub.EXPECT().Publish(gomock.Any(), "speculate", gomock.Any()).Return(nil)
	d := delivery(t, ctrl)
	d.EXPECT().Hold(PollDelayRunningMs)

	require.NoError(t, h.controller.Process(context.Background(), d))
}

// An unchanged status is not rewritten on every poll of a long build.
func TestProcess_UnchangedStatusSkipsWrite(t *testing.T) {
	ctrl := gomock.NewController(t)
	h := newTestHarness(t, ctrl, entity.BatchStateSpeculating)
	h.wanted()

	h.builds.EXPECT().Get(gomock.Any(), testBuildID).Return(testBuild(entity.BuildStatusRunning), nil)
	h.br.EXPECT().Status(gomock.Any(), gomock.Any()).Return(entity.BuildStatusRunning, nil, nil)
	// No Update expected.
	h.speculatePub.EXPECT().Publish(gomock.Any(), "speculate", gomock.Any()).Return(nil)
	d := delivery(t, ctrl)
	d.EXPECT().Hold(PollDelayRunningMs)

	require.NoError(t, h.controller.Process(context.Background(), d))
}

// TestProcess_StopsUnwantedBuilds covers the kill list: a running build is
// cancelled the moment nothing wants it — its path called off, its attempt
// superseded, its link naming a different build, or its whole batch halted —
// and the poll keeps running so a later poll records the stop.
func TestProcess_StopsUnwantedBuilds(t *testing.T) {
	tests := []struct {
		name       string
		batchState entity.BatchState
		setup      func(h *testHarness)
	}{
		{
			name:       "path cancelling",
			batchState: entity.BatchStateSpeculating,
			setup: func(h *testHarness) {
				h.pathSets.EXPECT().Get(gomock.Any(), testBatchID).Return(entity.SpeculationPathSet{
					Head: testBatchID,
					Paths: []entity.SpeculationPathEntry{
						{ID: testPathID, Status: entity.SpeculationPathStatusCancelling, Attempt: testAttempt},
					},
				}, nil)
			},
		},
		{
			name:       "path cancelled",
			batchState: entity.BatchStateSpeculating,
			setup: func(h *testHarness) {
				h.pathSets.EXPECT().Get(gomock.Any(), testBatchID).Return(entity.SpeculationPathSet{
					Head: testBatchID,
					Paths: []entity.SpeculationPathEntry{
						{ID: testPathID, Status: entity.SpeculationPathStatusCancelled, Attempt: testAttempt},
					},
				}, nil)
			},
		},
		{
			name:       "attempt superseded",
			batchState: entity.BatchStateSpeculating,
			setup: func(h *testHarness) {
				h.pathSets.EXPECT().Get(gomock.Any(), testBatchID).Return(entity.SpeculationPathSet{
					Head: testBatchID,
					Paths: []entity.SpeculationPathEntry{
						{ID: testPathID, Status: entity.SpeculationPathStatusPending, Attempt: testAttempt + 1},
					},
				}, nil)
			},
		},
		{
			name:       "link names another build",
			batchState: entity.BatchStateSpeculating,
			setup: func(h *testHarness) {
				h.pathSets.EXPECT().Get(gomock.Any(), testBatchID).Return(entity.SpeculationPathSet{
					Head: testBatchID,
					Paths: []entity.SpeculationPathEntry{
						{ID: testPathID, Status: entity.SpeculationPathStatusBuilding, Attempt: testAttempt},
					},
				}, nil)
				h.pathBuilds.EXPECT().Get(gomock.Any(), testPathID, testAttempt).Return(entity.PathBuild{
					PathID: testPathID, Attempt: testAttempt, BuildID: "build-winner",
				}, nil)
			},
		},
		{
			name:       "batch halted",
			batchState: entity.BatchStateCancelling,
			setup: func(h *testHarness) {
				// No kill-list reads: the batch state alone decides, so no
				// set/link expectations exist and any read fails the test.
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			h := newTestHarness(t, ctrl, tt.batchState)
			tt.setup(h)

			h.builds.EXPECT().Get(gomock.Any(), testBuildID).Return(testBuild(entity.BuildStatusRunning), nil)
			h.br.EXPECT().Status(gomock.Any(), gomock.Any()).Return(entity.BuildStatusRunning, nil, nil)
			h.br.EXPECT().Cancel(gomock.Any(), entity.BuildID{ID: testBuildID, Queue: "test-queue"}).Return(nil)

			h.speculatePub.EXPECT().Publish(gomock.Any(), "speculate", gomock.Any()).Return(nil)
			d := delivery(t, ctrl)
			d.EXPECT().Hold(PollDelayRunningMs)

			require.NoError(t, h.controller.Process(context.Background(), d))
		})
	}
}

// TestProcess_KeepsWantedBuilds is the inverse: a live entry on the build's own
// attempt, linked to this very build, must never be cancelled.
func TestProcess_KeepsWantedBuilds(t *testing.T) {
	for _, status := range []entity.SpeculationPathStatus{
		entity.SpeculationPathStatusPending,
		entity.SpeculationPathStatusBuilding,
		entity.SpeculationPathStatusPassed,
	} {
		t.Run(string(status), func(t *testing.T) {
			ctrl := gomock.NewController(t)
			h := newTestHarness(t, ctrl, entity.BatchStateSpeculating)

			h.pathSets.EXPECT().Get(gomock.Any(), testBatchID).Return(entity.SpeculationPathSet{
				Head: testBatchID,
				Paths: []entity.SpeculationPathEntry{
					{ID: testPathID, Status: status, Attempt: testAttempt},
				},
			}, nil)
			h.pathBuilds.EXPECT().Get(gomock.Any(), testPathID, testAttempt).Return(entity.PathBuild{
				PathID: testPathID, Attempt: testAttempt, BuildID: testBuildID,
			}, nil)

			h.builds.EXPECT().Get(gomock.Any(), testBuildID).Return(testBuild(entity.BuildStatusRunning), nil)
			h.br.EXPECT().Status(gomock.Any(), gomock.Any()).Return(entity.BuildStatusRunning, nil, nil)
			h.speculatePub.EXPECT().Publish(gomock.Any(), "speculate", gomock.Any()).Return(nil)
			d := delivery(t, ctrl)
			d.EXPECT().Hold(PollDelayRunningMs)

			// No Cancel: gomock fails the test if one happens.
			require.NoError(t, h.controller.Process(context.Background(), d))
		})
	}
}

// A kill list that cannot legitimately be missing keeps the build when it is:
// a cancel is irreversible, so store anomalies err toward keeping. The halted
// check still covers every real stop that matters for such a batch.
func TestProcess_AnomalousKillListKeepsTheBuild(t *testing.T) {
	tests := []struct {
		name  string
		setup func(h *testHarness)
	}{
		{
			name: "path set missing",
			setup: func(h *testHarness) {
				h.pathSets.EXPECT().Get(gomock.Any(), testBatchID).
					Return(entity.SpeculationPathSet{}, storage.ErrNotFound)
			},
		},
		{
			name: "entry missing from the set",
			setup: func(h *testHarness) {
				h.pathSets.EXPECT().Get(gomock.Any(), testBatchID).Return(entity.SpeculationPathSet{
					Head: testBatchID,
					Paths: []entity.SpeculationPathEntry{
						{ID: "some-other-path", Status: entity.SpeculationPathStatusBuilding, Attempt: 1},
					},
				}, nil)
			},
		},
		{
			name: "link missing",
			setup: func(h *testHarness) {
				h.pathSets.EXPECT().Get(gomock.Any(), testBatchID).Return(entity.SpeculationPathSet{
					Head: testBatchID,
					Paths: []entity.SpeculationPathEntry{
						{ID: testPathID, Status: entity.SpeculationPathStatusBuilding, Attempt: testAttempt},
					},
				}, nil)
				h.pathBuilds.EXPECT().Get(gomock.Any(), testPathID, testAttempt).
					Return(entity.PathBuild{}, storage.ErrNotFound)
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			h := newTestHarness(t, ctrl, entity.BatchStateSpeculating)
			tt.setup(h)

			h.builds.EXPECT().Get(gomock.Any(), testBuildID).Return(testBuild(entity.BuildStatusRunning), nil)
			h.br.EXPECT().Status(gomock.Any(), gomock.Any()).Return(entity.BuildStatusRunning, nil, nil)
			h.speculatePub.EXPECT().Publish(gomock.Any(), "speculate", gomock.Any()).Return(nil)
			d := delivery(t, ctrl)
			d.EXPECT().Hold(PollDelayRunningMs)

			// No Cancel: gomock fails the test if one happens.
			require.NoError(t, h.controller.Process(context.Background(), d))
		})
	}
}

// A failed Cancel must not fail the message: the held delivery is the only
// thing that will retry the cancel, so the poll survives and remakes the
// check.
func TestProcess_CancelFailureDoesNotFailThePoll(t *testing.T) {
	ctrl := gomock.NewController(t)
	h := newTestHarness(t, ctrl, entity.BatchStateCancelling)

	h.builds.EXPECT().Get(gomock.Any(), testBuildID).Return(testBuild(entity.BuildStatusRunning), nil)
	h.br.EXPECT().Status(gomock.Any(), gomock.Any()).Return(entity.BuildStatusRunning, nil, nil)
	h.br.EXPECT().Cancel(gomock.Any(), entity.BuildID{ID: testBuildID, Queue: "test-queue"}).
		Return(errors.New("runner unavailable"))

	h.speculatePub.EXPECT().Publish(gomock.Any(), "speculate", gomock.Any()).Return(nil)
	d := delivery(t, ctrl)
	d.EXPECT().Hold(PollDelayRunningMs)

	require.NoError(t, h.controller.Process(context.Background(), d))
}

// A build without path coordinates predates per-path dispatch. The batch state
// is the only kill list it has: no set or link is read for it.
func TestProcess_BuildWithoutPathChecksOnlyTheBatch(t *testing.T) {
	ctrl := gomock.NewController(t)
	h := newTestHarness(t, ctrl, entity.BatchStateSpeculating)

	legacy := testBuild(entity.BuildStatusRunning)
	legacy.PathID = ""
	legacy.Attempt = 0

	h.builds.EXPECT().Get(gomock.Any(), testBuildID).Return(legacy, nil)
	h.br.EXPECT().Status(gomock.Any(), gomock.Any()).Return(entity.BuildStatusRunning, nil, nil)
	h.speculatePub.EXPECT().Publish(gomock.Any(), "speculate", gomock.Any()).Return(nil)
	d := delivery(t, ctrl)
	d.EXPECT().Hold(PollDelayRunningMs)

	// No set/link reads and no Cancel: gomock fails the test on any of them.
	require.NoError(t, h.controller.Process(context.Background(), d))
}

// TestProcess_HaltedBatchStillRuns is the cancellation-correctness case. A
// cancelling batch reaches terminal only once its builds stop, and this loop is
// what stops them and watches them stop, so a halted batch must still be
// polled, cancelled, recorded and rescheduled. Short-circuiting strands it in
// Cancelling forever.
func TestProcess_HaltedBatchStillRuns(t *testing.T) {
	t.Run("cancels and holds for the next poll while the build runs", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		h := newTestHarness(t, ctrl, entity.BatchStateCancelling)

		h.builds.EXPECT().Get(gomock.Any(), testBuildID).Return(testBuild(entity.BuildStatusRunning), nil)
		h.br.EXPECT().Status(gomock.Any(), gomock.Any()).Return(entity.BuildStatusRunning, nil, nil)
		h.br.EXPECT().Cancel(gomock.Any(), entity.BuildID{ID: testBuildID, Queue: "test-queue"}).Return(nil)
		h.speculatePub.EXPECT().Publish(gomock.Any(), "speculate", gomock.Any()).Return(nil)
		d := delivery(t, ctrl)
		d.EXPECT().Hold(PollDelayRunningMs)

		require.NoError(t, h.controller.Process(context.Background(), d))
	})

	t.Run("still records the terminal status", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		h := newTestHarness(t, ctrl, entity.BatchStateCancelling)

		h.builds.EXPECT().Get(gomock.Any(), testBuildID).Return(testBuild(entity.BuildStatusRunning), nil)
		h.br.EXPECT().Status(gomock.Any(), gomock.Any()).Return(entity.BuildStatusCancelled, nil, nil)
		h.builds.EXPECT().Update(gomock.Any(), testBuild(entity.BuildStatusCancelled)).Return(nil)
		h.speculatePub.EXPECT().Publish(gomock.Any(), "speculate", gomock.Any()).Return(nil)

		// Terminal: no Cancel and no reschedule.
		require.NoError(t, h.controller.Process(context.Background(), delivery(t, ctrl)))
	})
}

func TestProcess_Errors(t *testing.T) {
	tests := []struct {
		name  string
		setup func(h *testHarness)
	}{
		{
			name: "build read failure",
			setup: func(h *testHarness) {
				h.builds.EXPECT().Get(gomock.Any(), testBuildID).
					Return(entity.Build{}, errors.New("connection reset"))
			},
		},
		{
			name: "status failure",
			setup: func(h *testHarness) {
				h.builds.EXPECT().Get(gomock.Any(), testBuildID).Return(testBuild(entity.BuildStatusRunning), nil)
				h.br.EXPECT().Status(gomock.Any(), gomock.Any()).
					Return(entity.BuildStatusUnknown, nil, errors.New("runner unavailable"))
			},
		},
		{
			name: "kill list set read failure",
			setup: func(h *testHarness) {
				h.builds.EXPECT().Get(gomock.Any(), testBuildID).Return(testBuild(entity.BuildStatusRunning), nil)
				h.br.EXPECT().Status(gomock.Any(), gomock.Any()).Return(entity.BuildStatusRunning, nil, nil)
				h.pathSets.EXPECT().Get(gomock.Any(), testBatchID).
					Return(entity.SpeculationPathSet{}, errors.New("connection reset"))
			},
		},
		{
			name: "kill list link read failure",
			setup: func(h *testHarness) {
				h.builds.EXPECT().Get(gomock.Any(), testBuildID).Return(testBuild(entity.BuildStatusRunning), nil)
				h.br.EXPECT().Status(gomock.Any(), gomock.Any()).Return(entity.BuildStatusRunning, nil, nil)
				h.pathSets.EXPECT().Get(gomock.Any(), testBatchID).Return(entity.SpeculationPathSet{
					Head: testBatchID,
					Paths: []entity.SpeculationPathEntry{
						{ID: testPathID, Status: entity.SpeculationPathStatusBuilding, Attempt: testAttempt},
					},
				}, nil)
				h.pathBuilds.EXPECT().Get(gomock.Any(), testPathID, testAttempt).
					Return(entity.PathBuild{}, errors.New("connection reset"))
			},
		},
		{
			name: "status write failure",
			setup: func(h *testHarness) {
				h.builds.EXPECT().Get(gomock.Any(), testBuildID).Return(testBuild(entity.BuildStatusRunning), nil)
				h.br.EXPECT().Status(gomock.Any(), gomock.Any()).Return(entity.BuildStatusSucceeded, nil, nil)
				h.builds.EXPECT().Update(gomock.Any(), gomock.Any()).
					Return(errors.New("connection reset"))
			},
		},
		{
			name: "speculate publish failure",
			setup: func(h *testHarness) {
				h.wanted()
				h.builds.EXPECT().Get(gomock.Any(), testBuildID).Return(testBuild(entity.BuildStatusRunning), nil)
				h.br.EXPECT().Status(gomock.Any(), gomock.Any()).Return(entity.BuildStatusRunning, nil, nil)
				h.speculatePub.EXPECT().Publish(gomock.Any(), gomock.Any(), gomock.Any()).
					Return(errors.New("queue down"))
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			h := newTestHarness(t, ctrl, entity.BatchStateSpeculating)
			tt.setup(h)

			require.Error(t, h.controller.Process(context.Background(), delivery(t, ctrl)))
		})
	}
}

// Build progress is reported to the members of the batch the build verifies,
// carrying the identity a customer can act on — which path, which attempt, and
// the runner's URL.
//
// "built" is success only. A head funds several paths at once, so a failed or
// cancelled build is not the request finishing anything: its path is refuted
// and what happens next is the speculate run's decision.
func TestProcess_ReportsBuildProgressToMembers(t *testing.T) {
	tests := []struct {
		name       string
		status     entity.BuildStatus
		wantEvents []entity.RequestEvent
	}{
		{
			name:       "running is building only",
			status:     entity.BuildStatusRunning,
			wantEvents: []entity.RequestEvent{entity.RequestEventBuilding},
		},
		{
			name:       "success is building then built",
			status:     entity.BuildStatusSucceeded,
			wantEvents: []entity.RequestEvent{entity.RequestEventBuilding, entity.RequestEventBuilt},
		},
		{
			name:       "failure is an attempt outcome",
			status:     entity.BuildStatusFailed,
			wantEvents: []entity.RequestEvent{entity.RequestEventBuilding, entity.RequestEventBuildFailed},
		},
		{
			name:       "cancellation is an attempt outcome",
			status:     entity.BuildStatusCancelled,
			wantEvents: []entity.RequestEvent{entity.RequestEventBuilding, entity.RequestEventBuildCancelled},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			h := newTestHarness(t, ctrl, entity.BatchStateSpeculating)

			h.builds.EXPECT().Get(gomock.Any(), testBuildID).Return(testBuild(entity.BuildStatusAccepted), nil)
			h.br.EXPECT().Status(gomock.Any(), gomock.Any()).Return(
				tt.status, entity.BuildMetadata{"url": "https://ci.example.com/builds/7"}, nil)
			h.builds.EXPECT().Update(gomock.Any(), testBuild(tt.status)).Return(nil)
			h.speculatePub.EXPECT().Publish(gomock.Any(), "speculate", gomock.Any()).Return(nil)
			if !tt.status.IsTerminal() {
				h.wanted()
				delivery := delivery(t, ctrl)
				delivery.EXPECT().Hold(gomock.Any())
				require.NoError(t, h.controller.Process(context.Background(), delivery))
			} else {
				require.NoError(t, h.controller.Process(context.Background(), delivery(t, ctrl)))
			}

			require.Len(t, h.logs, len(tt.wantEvents))
			for i, want := range tt.wantEvents {
				assert.Equal(t, entity.RequestLogTypeEvent, h.logs[i].Type)
				assert.Equal(t, want, h.logs[i].Event)
				// Nothing this stage records is a status, so the summary has
				// nothing here it could sit on.
				assert.Equal(t, entity.RequestStatusUnknown, h.logs[i].Status)
				assert.Equal(t, testRequestID, h.logs[i].RequestID)
				assert.Equal(t, testBatchID, h.logs[i].Metadata["batch_id"])
				assert.Equal(t, testBuildID, h.logs[i].Metadata["build_id"])
				assert.Equal(t, testPathID, h.logs[i].Metadata["path_id"])
				assert.Equal(t, "2", h.logs[i].Metadata["attempt"])
				assert.Equal(t, "https://ci.example.com/builds/7", h.logs[i].Metadata["build_url"])
				// Zero version: an event is not a transition of the request's
				// own state machine, and carrying a version would let the
				// materializer mistake it for one.
				assert.Zero(t, h.logs[i].RequestVersion)
			}
		})
	}
}

func TestProcess_BuildkiteCancellationRemainsInFlightUntilConfirmed(t *testing.T) {
	ctrl := gomock.NewController(t)
	h := newTestHarness(t, ctrl, entity.BatchStateSpeculating)
	states := make(chan string, 4)
	for _, state := range []string{"running", "canceling", "canceled", "canceled"} {
		states <- state
	}
	close(states)
	const buildURL = "https://buildkite.com/test-org/test-pipeline/builds/7"
	var cancellationRequests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch {
		case req.Method == http.MethodGet && req.URL.Path == "/builds/7":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(platformbuildkite.BuildResponse{Number: 7, State: <-states, WebURL: buildURL})
		case req.Method == http.MethodPut && req.URL.Path == "/builds/7/cancel":
			cancellationRequests.Add(1)
			w.WriteHeader(http.StatusOK)
		default:
			http.NotFound(w, req)
		}
	}))
	t.Cleanup(server.Close)
	client, err := phttp.NewClient(server.URL)
	require.NoError(t, err)
	runner := buildkitebuildrunner.NewBuildRunner(buildkitebuildrunner.Params{
		Config: buildrunner.Config{QueueName: "test-queue"},
		Client: platformbuildkite.NewClient(client),
		Logger: zaptest.NewLogger(t).Sugar(),
	})
	runners := buildrunnermock.NewMockFactory(ctrl)
	runners.EXPECT().For(buildrunner.Config{QueueName: "test-queue"}).Return(runner, nil).Times(4)
	h.controller.buildRunners = runners
	stored := testBuild(entity.BuildStatusAccepted)
	stored.ID = platformbuildkite.EncodeBuildNumber(7)
	h.builds.EXPECT().Get(gomock.Any(), stored.ID).DoAndReturn(func(context.Context, string) (entity.Build, error) {
		return stored, nil
	}).Times(4)
	h.builds.EXPECT().Update(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, build entity.Build) error {
		stored = build
		return nil
	}).Times(2)
	h.pathSets.EXPECT().Get(gomock.Any(), testBatchID).Return(entity.SpeculationPathSet{
		Head: testBatchID,
		Paths: []entity.SpeculationPathEntry{
			{ID: testPathID, Status: entity.SpeculationPathStatusBuilding, Attempt: testAttempt + 1},
		},
	}, nil).Times(2)
	h.speculatePub.EXPECT().Publish(gomock.Any(), "speculate", gomock.Any()).Return(nil).Times(4)
	payload, err := sqmq.MarshalID(sqmq.TopicKeyBuildSignal, stored.ID, "test-queue")
	require.NoError(t, err)
	message := entityqueue.NewMessage(stored.ID, payload, stored.ID, nil)
	message.Tenant = "test-queue"
	delivery := consumermock.NewMockDelivery(ctrl)
	delivery.EXPECT().Message().Return(message).AnyTimes()
	delivery.EXPECT().Attempt().Return(1).AnyTimes()
	delivery.EXPECT().Hold(PollDelayRunningMs).Times(2)

	for _, checkpoint := range []struct {
		status            entity.BuildStatus
		cancelledOutcomes int
	}{
		{entity.BuildStatusRunning, 0},
		{entity.BuildStatusRunning, 0},
		{entity.BuildStatusCancelled, 1},
		{entity.BuildStatusCancelled, 1},
	} {
		require.NoError(t, h.controller.Process(context.Background(), delivery))
		assert.Equal(t, checkpoint.status, stored.Status)
		var outcomes []entity.RequestLog
		for _, log := range h.logs {
			if log.Event == entity.RequestEventBuildCancelled {
				outcomes = append(outcomes, log)
			}
		}
		assert.Len(t, outcomes, checkpoint.cancelledOutcomes)
	}
	assert.Equal(t, int32(2), cancellationRequests.Load())
	require.Len(t, h.logs, 3)
	assert.Equal(t, h.logMessageIDs[0], h.logMessageIDs[1])
	assert.Equal(t, entity.RequestEventBuildCancelled, h.logs[2].Event)
	assert.Equal(t, map[string]string{
		"batch_id": testBatchID, "build_id": stored.ID, "path_id": testPathID, "attempt": "2", "build_url": buildURL,
	}, h.logs[2].Metadata)
	assert.Empty(t, h.logs[2].Status)
	assert.Zero(t, h.logs[2].RequestVersion)
}

func TestProcess_TerminalReportRetriesReuseOccurrences(t *testing.T) {
	for _, status := range []entity.BuildStatus{entity.BuildStatusFailed, entity.BuildStatusCancelled} {
		t.Run(string(status), func(t *testing.T) {
			ctrl := gomock.NewController(t)
			h := newTestHarness(t, ctrl, entity.BatchStateCancelled)
			gomock.InOrder(
				h.builds.EXPECT().Get(gomock.Any(), testBuildID).Return(testBuild(entity.BuildStatusRunning), nil),
				h.builds.EXPECT().Get(gomock.Any(), testBuildID).Return(testBuild(entity.BuildStatusRunning), nil),
				h.builds.EXPECT().Get(gomock.Any(), testBuildID).Return(testBuild(status), nil),
			)
			h.br.EXPECT().Status(gomock.Any(), gomock.Any()).Return(status, nil, nil).Times(3)
			writeErr := errors.New("status write failed")
			gomock.InOrder(
				h.builds.EXPECT().Update(gomock.Any(), testBuild(status)).DoAndReturn(func(context.Context, entity.Build) error {
					assert.Len(t, h.logs, 2)
					return writeErr
				}),
				h.builds.EXPECT().Update(gomock.Any(), testBuild(status)).Return(nil),
			)
			h.speculatePub.EXPECT().Publish(gomock.Any(), "speculate", gomock.Any()).Return(nil).Times(2)

			require.ErrorIs(t, h.controller.Process(context.Background(), delivery(t, ctrl)), writeErr)
			assert.NotContains(t, h.logs[1].Metadata, "build_url")
			require.NoError(t, h.controller.Process(context.Background(), delivery(t, ctrl)))
			require.Len(t, h.logMessageIDs, 4)
			assert.Equal(t, h.logMessageIDs[:2], h.logMessageIDs[2:])
			assert.NotEqual(t, h.logMessageIDs[0], h.logMessageIDs[1])
			require.NoError(t, h.controller.Process(context.Background(), delivery(t, ctrl)))
			assert.Len(t, h.logMessageIDs, 4)
		})
	}
}

// A poll that sees no change reports nothing. The entries are keyed on the
// build, so a repeat would dedupe anyway, but publishing one per poll would put
// a queue write behind every two-second tick of every live build.
func TestProcess_UnchangedStatusReportsNothing(t *testing.T) {
	ctrl := gomock.NewController(t)
	h := newTestHarness(t, ctrl, entity.BatchStateSpeculating)

	h.builds.EXPECT().Get(gomock.Any(), testBuildID).Return(testBuild(entity.BuildStatusRunning), nil)
	h.br.EXPECT().Status(gomock.Any(), gomock.Any()).Return(entity.BuildStatusRunning, nil, nil)
	h.wanted()
	h.speculatePub.EXPECT().Publish(gomock.Any(), "speculate", gomock.Any()).Return(nil)

	d := delivery(t, ctrl)
	d.EXPECT().Hold(gomock.Any())
	require.NoError(t, h.controller.Process(context.Background(), d))

	assert.Empty(t, h.logs)
}

// The report goes out before the build record moves. This branch is the only
// place a change of status is seen, so a report written after the record would
// be lost for good if it failed — the replay would read the updated record and
// take neither branch.
func TestProcess_ReportsBeforeRecordingStatus(t *testing.T) {
	for _, status := range []entity.BuildStatus{entity.BuildStatusSucceeded, entity.BuildStatusFailed, entity.BuildStatusCancelled} {
		t.Run(string(status), func(t *testing.T) {
			ctrl := gomock.NewController(t)
			h := newTestHarness(t, ctrl, entity.BatchStateSpeculating)
			h.builds.EXPECT().Get(gomock.Any(), testBuildID).Return(testBuild(entity.BuildStatusAccepted), nil)
			h.br.EXPECT().Status(gomock.Any(), gomock.Any()).Return(status, nil, nil)
			pub := queuemock.NewMockPublisher(ctrl)
			publishErr := errors.New("outcome enqueue failed")
			gomock.InOrder(
				pub.EXPECT().Publish(gomock.Any(), "log", gomock.Any()).Return(nil),
				pub.EXPECT().Publish(gomock.Any(), "log", gomock.Any()).Return(publishErr),
			)
			q := queuemock.NewMockQueue(ctrl)
			q.EXPECT().Publisher().Return(pub).AnyTimes()
			registry, err := consumer.NewTopicRegistry([]consumer.TopicConfig{
				{Key: topickey.TopicKeyLog, Name: "log", Queue: q},
			})
			require.NoError(t, err)
			h.controller.registry = registry

			require.ErrorIs(t, h.controller.Process(context.Background(), delivery(t, ctrl)), publishErr)
		})
	}
}

// A build is announced as started when it is first seen running, if wanted, and
// with its outcome when it finishes; who stopped a cancelled build is named.
func TestProcess_AnnouncesBuilds(t *testing.T) {
	const url = "https://buildkite.com/acme/ci/builds/42"
	wantedNowhere := func(h *testHarness) {
		h.pathSets.EXPECT().Get(gomock.Any(), testBatchID).Return(entity.SpeculationPathSet{
			Head: testBatchID,
			Paths: []entity.SpeculationPathEntry{
				{ID: testPathID, Status: entity.SpeculationPathStatusCancelling, Attempt: testAttempt},
			},
		}, nil).AnyTimes()
		h.pathBuilds.EXPECT().Get(gomock.Any(), testPathID, testAttempt).Return(entity.PathBuild{
			PathID: testPathID, Attempt: testAttempt, BuildID: testBuildID,
		}, nil).AnyTimes()
	}
	lostRace := func(h *testHarness) {
		h.pathSets.EXPECT().Get(gomock.Any(), testBatchID).Return(entity.SpeculationPathSet{
			Head: testBatchID,
			Paths: []entity.SpeculationPathEntry{
				{ID: testPathID, Status: entity.SpeculationPathStatusBuilding, Attempt: testAttempt},
			},
		}, nil).AnyTimes()
		h.pathBuilds.EXPECT().Get(gomock.Any(), testPathID, testAttempt).Return(entity.PathBuild{
			PathID: testPathID, Attempt: testAttempt, BuildID: "build-winner",
		}, nil).AnyTimes()
	}

	tests := []struct {
		name string
		from entity.BuildStatus
		to   entity.BuildStatus
		// kill wires the kill-list reads; nil means the build is wanted.
		kill       func(*testHarness)
		publishErr error
		wantErr    bool
		// wantEvent is the announced build event, empty for none.
		wantEvent       hookevent.BuildEvent
		wantCancelledBy string
		wantLogs        []entity.RequestEvent
	}{
		{name: "a build first seen running is announced started", from: entity.BuildStatusAccepted, to: entity.BuildStatusRunning,
			wantEvent: hookevent.BuildEventStarted, wantLogs: []entity.RequestEvent{entity.RequestEventBuilding}},
		{name: "a build being stopped is not announced started", from: entity.BuildStatusAccepted, to: entity.BuildStatusRunning,
			kill: wantedNowhere, wantLogs: []entity.RequestEvent{entity.RequestEventBuilding}},
		{name: "a build that lost its dispatch race is not announced started", from: entity.BuildStatusAccepted, to: entity.BuildStatusRunning,
			kill: lostRace, wantLogs: []entity.RequestEvent{entity.RequestEventBuilding}},
		{name: "a build seen finished before running is announced finished only", from: entity.BuildStatusAccepted, to: entity.BuildStatusSucceeded,
			wantEvent: hookevent.BuildEventSucceeded, wantLogs: []entity.RequestEvent{entity.RequestEventBuilding, entity.RequestEventBuilt}},
		{name: "a passed build", from: entity.BuildStatusRunning, to: entity.BuildStatusSucceeded,
			wantEvent: hookevent.BuildEventSucceeded, wantLogs: []entity.RequestEvent{entity.RequestEventBuilding, entity.RequestEventBuilt}},
		{name: "a failed build", from: entity.BuildStatusRunning, to: entity.BuildStatusFailed,
			wantEvent: hookevent.BuildEventFailed, wantLogs: []entity.RequestEvent{entity.RequestEventBuilding, entity.RequestEventBuildFailed}},
		{name: "a build SubmitQueue stopped is cancelled by SubmitQueue", from: entity.BuildStatusRunning, to: entity.BuildStatusCancelled,
			kill: wantedNowhere, wantEvent: hookevent.BuildEventCancelled, wantCancelledBy: hookevent.CancelledBySubmitQueue,
			wantLogs: []entity.RequestEvent{entity.RequestEventBuilding, entity.RequestEventBuildCancelled}},
		{name: "a build cancelled at the runner names no canceller", from: entity.BuildStatusRunning, to: entity.BuildStatusCancelled,
			wantEvent: hookevent.BuildEventCancelled, wantLogs: []entity.RequestEvent{entity.RequestEventBuilding, entity.RequestEventBuildCancelled}},
		{name: "a finished build that lost its dispatch race is not announced", from: entity.BuildStatusRunning, to: entity.BuildStatusCancelled,
			kill: lostRace, wantLogs: []entity.RequestEvent{entity.RequestEventBuilding, entity.RequestEventBuildCancelled}},
		{name: "a failed announcement fails the poll before the record moves", from: entity.BuildStatusAccepted, to: entity.BuildStatusRunning,
			publishErr: fmt.Errorf("hook queue down"), wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			h := newTestHarness(t, ctrl, entity.BatchStateSpeculating)
			events := h.withHooks(t, ctrl, tt.publishErr)
			if tt.kill != nil {
				tt.kill(h)
			} else {
				h.wanted()
			}
			h.br.EXPECT().Cancel(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
			h.builds.EXPECT().Get(gomock.Any(), testBuildID).Return(testBuild(tt.from), nil)
			h.br.EXPECT().Status(gomock.Any(), gomock.Any()).Return(tt.to, entity.BuildMetadata{"url": url}, nil)
			d := delivery(t, ctrl)
			if !tt.wantErr {
				h.builds.EXPECT().Update(gomock.Any(), testBuild(tt.to)).Return(nil)
				h.speculatePub.EXPECT().Publish(gomock.Any(), "speculate", gomock.Any()).Return(nil)
				d.EXPECT().Hold(gomock.Any()).AnyTimes()
			}

			err := h.controller.Process(context.Background(), d)

			if tt.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			var gotLogs []entity.RequestEvent
			for _, log := range h.logs {
				gotLogs = append(gotLogs, log.Event)
			}
			assert.Equal(t, tt.wantLogs, gotLogs)
			if tt.wantEvent == "" {
				assert.Empty(t, *events)
				return
			}
			require.Len(t, *events, 1)
			fields := (*events)[0].GetPayload().GetFields()
			assert.Equal(t, string(tt.wantEvent), fields[hookevent.PayloadKeyBuildEvent].GetStringValue())
			assert.Equal(t, url, fields[hookevent.PayloadKeyBuildURL].GetStringValue())
			assert.Equal(t, tt.wantCancelledBy, fields[hookevent.PayloadKeyCancelledBy].GetStringValue())
			assert.Equal(t, []any{map[string]any{
				hookevent.PayloadKeyRequestID:  testRequestID,
				hookevent.PayloadKeyChangeURIs: []any{"github://github.com/o/r/pull/1/abc"},
			}}, fields[hookevent.PayloadKeyRequests].GetListValue().AsSlice())
		})
	}
}

func TestProcess_AnnouncesTheRequestsOnTheBuildsPath(t *testing.T) {
	ownRequest := map[string]any{
		hookevent.PayloadKeyRequestID:  testRequestID,
		hookevent.PayloadKeyChangeURIs: []any{"github://github.com/o/r/pull/1/abc"},
	}
	baseRequest := map[string]any{
		hookevent.PayloadKeyRequestID:  testBaseRequestID,
		hookevent.PayloadKeyChangeURIs: []any{"github://github.com/o/r/pull/0/def"},
	}
	tests := []struct {
		name         string
		paths        []entity.SpeculationPathEntry
		wantRequests []any
	}{
		{
			name: "a path assuming a batch lands names that batch's requests first",
			paths: []entity.SpeculationPathEntry{{ID: testPathID, Status: entity.SpeculationPathStatusBuilding, Attempt: testAttempt,
				Path: entity.SpeculationPath{Head: testBatchID, Dependencies: []entity.PathDependency{
					{Batch: testBaseBatchID, Assumption: entity.DependencyAssumptionSucceeds},
					{Batch: "failing-batch", Assumption: entity.DependencyAssumptionFails},
				}}}},
			wantRequests: []any{baseRequest, ownRequest},
		},
		{
			name:         "a path gone from the set names only the batch's requests",
			wantRequests: []any{ownRequest},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			h := newTestHarness(t, ctrl, entity.BatchStateSpeculating)
			events := h.withHooks(t, ctrl, nil)
			h.pathSets.EXPECT().Get(gomock.Any(), testBatchID).Return(entity.SpeculationPathSet{Head: testBatchID, Paths: tt.paths}, nil).AnyTimes()
			h.pathBuilds.EXPECT().Get(gomock.Any(), testPathID, testAttempt).Return(entity.PathBuild{
				PathID: testPathID, Attempt: testAttempt, BuildID: testBuildID,
			}, nil).AnyTimes()
			h.batchStore.EXPECT().Get(gomock.Any(), testBaseBatchID).Return(entity.Batch{
				ID: testBaseBatchID, Queue: "test-queue", Contains: []string{testBaseRequestID}, State: entity.BatchStateSpeculating,
			}, nil).AnyTimes()
			h.builds.EXPECT().Get(gomock.Any(), testBuildID).Return(testBuild(entity.BuildStatusAccepted), nil)
			h.br.EXPECT().Status(gomock.Any(), gomock.Any()).Return(entity.BuildStatusRunning, entity.BuildMetadata{}, nil)
			h.builds.EXPECT().Update(gomock.Any(), testBuild(entity.BuildStatusRunning)).Return(nil)
			h.speculatePub.EXPECT().Publish(gomock.Any(), "speculate", gomock.Any()).Return(nil).AnyTimes()
			d := delivery(t, ctrl)
			d.EXPECT().Hold(gomock.Any()).AnyTimes()

			require.NoError(t, h.controller.Process(context.Background(), d))

			require.Len(t, *events, 1)
			fields := (*events)[0].GetPayload().GetFields()
			assert.Equal(t, string(hookevent.BuildEventStarted), fields[hookevent.PayloadKeyBuildEvent].GetStringValue())
			assert.Equal(t, tt.wantRequests, fields[hookevent.PayloadKeyRequests].GetListValue().AsSlice())
		})
	}
}
