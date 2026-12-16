// Copyright (c) 2026 Uber Technologies, Inc.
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

package schedulingmetrics

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/uber-go/tally"
	entityqueue "github.com/uber/submitqueue/platform/base/messagequeue"
	"github.com/uber/submitqueue/platform/extension/consumergate"
	gatemock "github.com/uber/submitqueue/platform/extension/consumergate/mock"
	"github.com/uber/submitqueue/stovepipe/core/queueconfig"
	"github.com/uber/submitqueue/stovepipe/core/requestlog"
	"github.com/uber/submitqueue/stovepipe/entity"
	"github.com/uber/submitqueue/stovepipe/extension/buildrunner"
	runnermock "github.com/uber/submitqueue/stovepipe/extension/buildrunner/mock"
	configmock "github.com/uber/submitqueue/stovepipe/extension/queueconfig/mock"
	"github.com/uber/submitqueue/stovepipe/extension/sourcecontrol"
	sourcemock "github.com/uber/submitqueue/stovepipe/extension/sourcecontrol/mock"
	"github.com/uber/submitqueue/stovepipe/extension/storage"
	storagemock "github.com/uber/submitqueue/stovepipe/extension/storage/mock"
	"go.uber.org/mock/gomock"
)

const _sampleTimeMs int64 = 1000000

type taskFixture struct {
	queueRow               entity.Queue
	activeRequestIDs       []string
	requests               map[string]entity.Request
	logs                   map[string][]entity.RequestLog
	builds                 map[string]entity.Build
	deletedRequestIDs      []string
	concurrencyLimit       int32
	failurePoint           string
	processPaused          bool
	dispatchPaused         bool
	liveBuildStatuses      map[string]entity.BuildStatus
	onRequestRead          func(string)
	projectAnalysisEnabled bool
	issueTracking          entity.IssueTrackingState
	projectTracking        entity.ProjectTrackingState
}

func testRequest(id string, state entity.RequestState, buildID string) entity.Request {
	return entity.Request{
		ID:      id,
		BuildID: buildID,
		Queue:   "q",
		URI:     "head",
		State:   state,
		Version: 2,
	}
}

func admissionLog(id string) entity.RequestLog {
	log := requestlog.NewRequestEventLog(testRequest(id, entity.RequestStateProcessing, ""), entity.RequestEventAdmitted, id, nil)
	log.TimestampMs = _sampleTimeMs - 180000
	return log
}

func buildLog(id, buildID string, event entity.RequestEvent, ageMs int64) entity.RequestLog {
	log := requestlog.NewRequestEventLog(testRequest(id, entity.RequestStateProcessing, buildID), event, buildID,
		map[string]string{requestlog.MetadataKeyBuildID: buildID})
	log.TimestampMs = _sampleTimeMs - ageMs
	return log
}

func (f *taskFixture) newTask(t *testing.T) (*task, tally.TestScope) {
	t.Helper()

	ctrl := gomock.NewController(t)
	store := storagemock.NewMockStorage(ctrl)
	stores := storagemock.NewMockFactory(ctrl)
	runners := runnermock.NewMockFactory(ctrl)
	runner := runnermock.NewMockBuildRunner(ctrl)
	gate := gatemock.NewMockGate(ctrl)
	processEntry := gatemock.NewMockEntry(ctrl)
	buildEntry := gatemock.NewMockEntry(ctrl)
	queues := storagemock.NewMockQueueStore(ctrl)
	active := storagemock.NewMockActiveRequestStore(ctrl)
	requests := storagemock.NewMockRequestStore(ctrl)
	logs := storagemock.NewMockRequestLogStore(ctrl)
	builds := storagemock.NewMockBuildStore(ctrl)
	issues := storagemock.NewMockIssueTrackingStore(ctrl)
	projects := storagemock.NewMockProjectTrackingStore(ctrl)
	configs := configmock.NewMockStore(ctrl)
	sources := sourcemock.NewMockFactory(ctrl)
	source := sourcemock.NewMockSourceControl(ctrl)

	failed := func(stage string) error {
		if f.failurePoint == stage {
			return errors.New(stage)
		}

		return nil
	}

	stores.EXPECT().For(storage.Config{QueueName: "q"}).Return(store, failed("storage resolution")).AnyTimes()

	runners.EXPECT().For(buildrunner.Config{QueueName: "q"}).Return(runner, failed("runner resolution")).AnyTimes()
	runner.EXPECT().Status(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, buildID entity.BuildID) (entity.BuildStatus, entity.BuildMetadata, error) {
			status, ok := f.liveBuildStatuses[buildID.ID]
			if !ok {
				status = f.builds[buildID.ID].Status
			}

			return status, nil, failed("live status")
		},
	).AnyTimes()

	gate.EXPECT().Enter(gomock.Any(), consumergate.Key{
		ConsumerGroup: "process-group",
		Partition: entityqueue.PartitionIdentity{
			Tenant:       "q",
			PartitionKey: "q",
		},
	}).Return(processEntry, failed("process gate")).AnyTimes()

	gate.EXPECT().Enter(gomock.Any(), gomock.Cond(func(key consumergate.Key) bool {
		return key.ConsumerGroup == "build-group"
	})).DoAndReturn(func(_ context.Context, key consumergate.Key) (consumergate.Entry, error) {
		require.Equal(t, "q", key.Partition.Tenant)
		require.Contains(t, f.requests, key.Partition.PartitionKey)
		return buildEntry, failed("build gate")
	}).AnyTimes()

	processEntry.EXPECT().Blocked().Return(f.processPaused).AnyTimes()
	buildEntry.EXPECT().Blocked().Return(f.dispatchPaused).AnyTimes()

	store.EXPECT().GetQueueStore().Return(queues).AnyTimes()
	store.EXPECT().GetActiveRequestStore().Return(active).AnyTimes()
	store.EXPECT().GetRequestStore().Return(requests).AnyTimes()
	store.EXPECT().GetRequestLogStore().Return(logs).AnyTimes()
	store.EXPECT().GetBuildStore().Return(builds).AnyTimes()
	store.EXPECT().GetIssueTrackingStore().Return(issues).AnyTimes()
	store.EXPECT().GetProjectTrackingStore().Return(projects).AnyTimes()
	issues.EXPECT().Get(gomock.Any()).DoAndReturn(func(context.Context) (entity.IssueTrackingState, error) {
		if f.issueTracking.Version == 0 {
			return entity.IssueTrackingState{}, storage.ErrNotFound
		}
		return f.issueTracking, nil
	}).AnyTimes()
	projects.EXPECT().Get(gomock.Any()).DoAndReturn(func(context.Context) (entity.ProjectTrackingState, error) {
		if f.projectTracking.Version == 0 {
			return entity.ProjectTrackingState{}, storage.ErrNotFound
		}
		return f.projectTracking, nil
	}).AnyTimes()

	queueConfig := queueconfig.QueueConfig{
		Stages: queueconfig.Stages{
			ProjectAnalysis: queueconfig.ProjectAnalysis{Enabled: f.projectAnalysisEnabled},
			Process: queueconfig.Process{
				MaxConcurrent: f.concurrencyLimit,
			},
		},
	}
	configs.EXPECT().Get(gomock.Any(), "q").Return(queueConfig, failed("config")).AnyTimes()

	sources.EXPECT().For(sourcecontrol.Config{QueueName: "q"}).Return(source, failed("source resolution")).AnyTimes()
	source.EXPECT().Latest(gomock.Any()).Return("head", failed("head")).AnyTimes()

	queues.EXPECT().Get(gomock.Any(), "q").DoAndReturn(func(context.Context, string) (entity.Queue, error) {
		queueRow := f.queueRow
		if f.failurePoint == "missing queue" {
			return entity.Queue{}, storage.ErrNotFound
		}

		return queueRow, failed("queue")
	}).AnyTimes()

	active.EXPECT().List(gomock.Any(), gomock.Any(), _pageSize).DoAndReturn(func(_ context.Context, after string, limit int) ([]string, error) {
		var ids []string
		for _, id := range f.activeRequestIDs {
			if id > after && len(ids) < limit {
				ids = append(ids, id)
			}
		}

		return ids, failed("index")
	}).AnyTimes()

	active.EXPECT().Delete(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, id string) error {
		f.deletedRequestIDs = append(f.deletedRequestIDs, id)
		return failed("delete")
	}).AnyTimes()

	requests.EXPECT().Get(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, id string) (entity.Request, error) {
		if err := failed("request"); err != nil {
			return entity.Request{}, err
		}

		if f.onRequestRead != nil {
			f.onRequestRead(id)
		}

		request, ok := f.requests[id]
		if !ok {
			return entity.Request{}, storage.ErrNotFound
		}

		return request, nil
	}).AnyTimes()

	logs.EXPECT().Get(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, requestID, logID string) (entity.RequestLog, error) {
			if err := failed("history"); err != nil {
				return entity.RequestLog{}, err
			}
			for _, log := range f.logs[requestID] {
				if log.ID == logID {
					return log, failed(string(log.Event))
				}
			}
			return entity.RequestLog{}, storage.ErrNotFound
		},
	).AnyTimes()

	builds.EXPECT().Get(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, id string) (entity.Build, error) {
		if err := failed("build"); err != nil {
			return entity.Build{}, err
		}

		build, ok := f.builds[id]
		if !ok {
			return entity.Build{}, storage.ErrNotFound
		}

		return build, nil
	}).AnyTimes()

	scope := tally.NewTestScope("stovepipe", nil)
	c := NewTask(scope, stores, configs, sources, runners, gate, ConsumerGroups{
		Process: "process-group",
		Build:   "build-group",
	}).(*task)
	c.now = func() time.Time { return time.UnixMilli(_sampleTimeMs) }

	return c, scope
}

func TestRetainTerminalRequestsUntilTrackingEnds(t *testing.T) {
	for _, tt := range []struct {
		name           string
		issues         entity.IssueTrackingPhase
		projects       entity.ProjectTrackingPhase
		projectEnabled bool
		deleted        bool
	}{
		{name: "issue tracker never started"},
		{name: "issue refresh is not terminal", issues: entity.IssueTrackingPhaseRefreshed},
		{name: "issue finalization pending", issues: entity.IssueTrackingPhaseFinalizing},
		{name: "issue tracking finished", issues: entity.IssueTrackingPhaseFinalized, deleted: true},
		{name: "issue tracking abandoned", issues: entity.IssueTrackingPhaseAbandoned, deleted: true},
		{name: "project tracker never started", issues: entity.IssueTrackingPhaseFinalized, projectEnabled: true},
		{name: "project tracking pending", issues: entity.IssueTrackingPhaseFinalized, projects: entity.ProjectTrackingPhaseRefreshing, projectEnabled: true},
		{name: "both trackers finished", issues: entity.IssueTrackingPhaseFinalized, projects: entity.ProjectTrackingPhaseFinalized, projectEnabled: true, deleted: true},
		{name: "project tracking abandoned", issues: entity.IssueTrackingPhaseFinalized, projects: entity.ProjectTrackingPhaseAbandoned, projectEnabled: true, deleted: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			request := testRequest("2", entity.RequestStateFailed, "b")
			request.TerminalBuildID = "b"
			f := taskFixture{
				queueRow:               entity.Queue{Name: "q", LatestRequestID: "2"},
				activeRequestIDs:       []string{"2"},
				requests:               map[string]entity.Request{"2": request},
				projectAnalysisEnabled: tt.projectEnabled,
			}
			if tt.issues != "" {
				f.issueTracking = entity.IssueTrackingState{
					RequestID: "2", BuildID: "b", NotificationID: "job", Phase: tt.issues, Version: 1,
					Finalize: tt.issues != entity.IssueTrackingPhaseRefreshed,
				}
			}
			if tt.projects != "" {
				f.projectTracking = entity.ProjectTrackingState{RequestID: "2", Phase: tt.projects, Version: 1}
			}
			c, _ := f.newTask(t)
			result, err := c.collectSnapshot(context.Background(), "q")
			require.NoError(t, err)
			require.Zero(t, result.processingRequestCount)
			require.Zero(t, result.pendingRequestCount)
			if tt.deleted {
				require.Equal(t, []string{"2"}, f.deletedRequestIDs)
			} else {
				require.Empty(t, f.deletedRequestIDs)
			}
		})
	}
}

func TestCollectSchedulingSnapshot(t *testing.T) {
	for _, tt := range []struct {
		name      string
		configure func(*taskFixture)
		want      schedulingSnapshot
		wantErr   bool
		deleted   []string
	}{
		{
			name: "healthy idle",
		},
		{
			name: "new head awaits ingestion",
			want: schedulingSnapshot{
				headPendingIngestion: true,
			},
			configure: func(f *taskFixture) {
				request := f.requests["2"]
				request.URI = "old"
				f.requests["2"] = request
			},
		},
		{
			name: "cold start",
			want: schedulingSnapshot{
				headPendingIngestion: true,
			},
			configure: func(f *taskFixture) {
				f.failurePoint = "missing queue"
			},
		},
		{
			name: "cold start retains the process pause state",
			configure: func(f *taskFixture) {
				f.failurePoint = "missing queue"
				f.processPaused = true
			},
			want: schedulingSnapshot{headPendingIngestion: true, processPaused: true},
		},
		{
			name: "obsolete accepted request needs no build",
			configure: func(f *taskFixture) {
				f.activeRequestIDs = []string{"1"}
				f.requests["1"] = testRequest("1", entity.RequestStateAccepted, "")
			},
		},
		{
			name: "eligible pending requests are counted",
			want: schedulingSnapshot{
				pendingRequestCount: 1,
			},
			configure: func(f *taskFixture) {
				f.activeRequestIDs = []string{"2"}
				f.requests["2"] = testRequest("2", entity.RequestStateAccepted, "")
			},
		},
		{
			name: "pending requests remain visible while process is paused",
			want: schedulingSnapshot{
				pendingRequestCount: 1,
				processPaused:       true,
			},
			configure: func(f *taskFixture) {
				f.activeRequestIDs = []string{"2"}
				f.requests["2"] = testRequest("2", entity.RequestStateAccepted, "")
				f.processPaused = true
			},
		},
		{
			name: "older full request still needs admission",
			want: schedulingSnapshot{
				pendingRequestCount: 1,
			},
			configure: func(f *taskFixture) {
				f.activeRequestIDs = []string{"1"}
				request := testRequest("1", entity.RequestStateAccepted, "")
				request.BuildStrategy = entity.BuildStrategyFull
				f.requests["1"] = request
			},
		},
		{
			name: "new accepted request precedes latest pointer update",
			want: schedulingSnapshot{
				pendingRequestCount: 1,
			},
			configure: func(f *taskFixture) {
				f.activeRequestIDs = []string{"3"}
				f.requests["3"] = testRequest("3", entity.RequestStateAccepted, "")
			},
		},
		{
			name: "accepted request awaits initial latest pointer",
			want: schedulingSnapshot{
				headPendingIngestion: true,
			},
			configure: func(f *taskFixture) {
				f.queueRow.LatestRequestID = ""
				f.activeRequestIDs = []string{"1"}
				f.requests["1"] = testRequest("1", entity.RequestStateAccepted, "")
			},
		},
		{
			name: "pending and processing requests are counted independently",
			want: schedulingSnapshot{
				pendingRequestCount:    1,
				processingRequestCount: 1,
				runningBuildCount:      1,
				oldestActiveBuildAtMs:  _sampleTimeMs - 120000,
			},
			configure: func(f *taskFixture) {
				f.queueRow.InFlightCount = 1
				f.activeRequestIDs = []string{"1", "2"}
				f.requests["1"] = testRequest("1", entity.RequestStateProcessing, "b")
				f.requests["2"] = testRequest("2", entity.RequestStateAccepted, "")
				f.logs["1"] = []entity.RequestLog{admissionLog("1"), buildLog("1", "b", entity.RequestEventBuildTriggered, 120000)}
			},
		},
		{
			name: "dispatch gap",
			want: schedulingSnapshot{
				processingRequestCount:    1,
				oldestPendingDispatchAtMs: _sampleTimeMs - 180000,
			},
			configure: func(f *taskFixture) {
				f.queueRow.InFlightCount = 1
				f.activeRequestIDs = []string{"2"}
				f.requests["2"] = testRequest("2", entity.RequestStateProcessing, "")
				f.logs["2"] = []entity.RequestLog{admissionLog("2")}
			},
		},
		{
			name: "oldest pending dispatch across requests",
			configure: func(f *taskFixture) {
				f.activeRequestIDs = []string{"1", "2"}
				f.requests["1"] = testRequest("1", entity.RequestStateProcessing, "")
				f.requests["2"] = testRequest("2", entity.RequestStateProcessing, "")
				older := admissionLog("2")
				older.TimestampMs = _sampleTimeMs - 240000
				f.logs["1"] = []entity.RequestLog{admissionLog("1")}
				f.logs["2"] = []entity.RequestLog{older}
			},
			want: schedulingSnapshot{processingRequestCount: 2, oldestPendingDispatchAtMs: _sampleTimeMs - 240000},
		},
		{
			name: "associated build precedes trigger recording",
			want: schedulingSnapshot{
				processingRequestCount:    1,
				runningBuildCount:         1,
				oldestPendingDispatchAtMs: _sampleTimeMs - 180000,
			},
			configure: func(f *taskFixture) {
				f.activeRequestIDs = []string{"1"}
				f.requests["1"] = testRequest("1", entity.RequestStateProcessing, "b")
				f.logs["1"] = []entity.RequestLog{admissionLog("1")}
			},
		},
		{
			name: "paused dispatch does not hide an associated build",
			want: schedulingSnapshot{
				processingRequestCount: 1,
				runningBuildCount:      1,
			},
			configure: func(f *taskFixture) {
				f.activeRequestIDs = []string{"1"}
				f.requests["1"] = testRequest("1", entity.RequestStateProcessing, "b")
				f.logs["1"] = []entity.RequestLog{admissionLog("1")}
				f.dispatchPaused = true
			},
		},
		{
			name: "paused dispatch is not a dispatch gap",
			want: schedulingSnapshot{
				processingRequestCount: 1,
			},
			configure: func(f *taskFixture) {
				f.activeRequestIDs = []string{"1"}
				f.requests["1"] = testRequest("1", entity.RequestStateProcessing, "")
				f.logs["1"] = []entity.RequestLog{admissionLog("1")}
				f.dispatchPaused = true
			},
		},
		{
			name: "processing count is independent of cached slots",
			want: schedulingSnapshot{
				pendingRequestCount:    1,
				processingRequestCount: 1,
				runningBuildCount:      1,
				oldestActiveBuildAtMs:  _sampleTimeMs - 120000,
			},
			configure: func(f *taskFixture) {
				f.activeRequestIDs = []string{"1", "2"}
				f.requests["1"] = testRequest("1", entity.RequestStateProcessing, "b")
				f.requests["2"] = testRequest("2", entity.RequestStateAccepted, "")
				f.logs["1"] = []entity.RequestLog{admissionLog("1"), buildLog("1", "b", entity.RequestEventBuildTriggered, 120000)}
			},
		},
		{
			name: "live completion does not masquerade as long running",
			want: schedulingSnapshot{
				processingRequestCount:     1,
				unrecordedBuildCompletions: 1,
			},
			configure: func(f *taskFixture) {
				f.activeRequestIDs = []string{"1"}
				f.requests["1"] = testRequest("1", entity.RequestStateProcessing, "b")
				f.logs["1"] = []entity.RequestLog{admissionLog("1"), buildLog("1", "b", entity.RequestEventBuildTriggered, 120000)}
				f.liveBuildStatuses = map[string]entity.BuildStatus{"b": entity.BuildStatusSucceeded}
			},
		},
		{
			name: "build belonging to another request cannot contribute",
			configure: func(f *taskFixture) {
				f.activeRequestIDs = []string{"1"}
				f.requests["1"] = testRequest("1", entity.RequestStateProcessing, "b")
				f.logs["1"] = []entity.RequestLog{admissionLog("1"), buildLog("1", "b", entity.RequestEventBuildTriggered, 120000)}
				build := f.builds["b"]
				build.RequestID = "other"
				f.builds["b"] = build
			},
			wantErr: true,
		},
		{
			name: "unknown live build cannot report healthy",
			configure: func(f *taskFixture) {
				f.activeRequestIDs = []string{"1"}
				f.requests["1"] = testRequest("1", entity.RequestStateProcessing, "b")
				f.logs["1"] = []entity.RequestLog{admissionLog("1"), buildLog("1", "b", entity.RequestEventBuildTriggered, 120000)}
				f.liveBuildStatuses = map[string]entity.BuildStatus{"b": entity.BuildStatusUnknown}
			},
			wantErr: true,
		},
		{
			name: "live status resolves unknown cached state",
			want: schedulingSnapshot{
				processingRequestCount: 1,
				runningBuildCount:      1,
				oldestActiveBuildAtMs:  _sampleTimeMs - 120000,
			},
			configure: func(f *taskFixture) {
				f.activeRequestIDs = []string{"1"}
				f.requests["1"] = testRequest("1", entity.RequestStateProcessing, "b")
				f.logs["1"] = []entity.RequestLog{admissionLog("1"), buildLog("1", "b", entity.RequestEventBuildTriggered, 120000)}
				f.builds["b"] = entity.Build{
					ID:        "b",
					RequestID: "1",
				}
				f.liveBuildStatuses = map[string]entity.BuildStatus{"b": entity.BuildStatusRunning}
			},
		},
		{
			name: "queued build",
			want: schedulingSnapshot{
				processingRequestCount: 1,
				queuedBuildCount:       1,
				oldestActiveBuildAtMs:  _sampleTimeMs - 120000,
			},
			configure: func(f *taskFixture) {
				f.activeRequestIDs = []string{"1"}
				f.requests["1"] = testRequest("1", entity.RequestStateProcessing, "b")
				f.logs["1"] = []entity.RequestLog{admissionLog("1"), buildLog("1", "b", entity.RequestEventBuildTriggered, 120000)}
				build := f.builds["b"]
				build.Status = entity.BuildStatusAccepted
				f.builds["b"] = build
			},
		},
		{
			name: "queued and running builds retain the oldest trigger",
			want: schedulingSnapshot{
				processingRequestCount: 2,
				queuedBuildCount:       1,
				runningBuildCount:      1,
				oldestActiveBuildAtMs:  _sampleTimeMs - 120000,
			},
			configure: func(f *taskFixture) {
				f.concurrencyLimit = 2
				f.queueRow.InFlightCount = 2
				f.activeRequestIDs = []string{"1", "2"}
				f.requests["1"] = testRequest("1", entity.RequestStateProcessing, "b")
				f.requests["2"] = testRequest("2", entity.RequestStateProcessing, "c")
				f.logs["1"] = []entity.RequestLog{admissionLog("1"), buildLog("1", "b", entity.RequestEventBuildTriggered, 120000)}
				f.logs["2"] = []entity.RequestLog{admissionLog("2"), buildLog("2", "c", entity.RequestEventBuildTriggered, 60000)}
				f.builds["c"] = entity.Build{
					ID:        "c",
					RequestID: "2",
					Status:    entity.BuildStatusAccepted,
				}
			},
		},
		{
			name: "cached slots remain visible without processing requests",
			configure: func(f *taskFixture) {
				f.queueRow.InFlightCount = 1
			},
		},
		{
			name: "terminal cleanup",
			configure: func(f *taskFixture) {
				f.activeRequestIDs = []string{"2"}
			},
			deleted: []string{"2"},
		},
		{
			name: "missing indexed request is unknown",
			configure: func(f *taskFixture) {
				f.activeRequestIDs = []string{"missing"}
			},
			wantErr: true,
		},
		{
			name: "unindexed active latest is unknown",
			configure: func(f *taskFixture) {
				f.requests["2"] = testRequest("2", entity.RequestStateProcessing, "")
			},
			wantErr: true,
		},
		{
			name: "missing admission event is unknown",
			configure: func(f *taskFixture) {
				f.activeRequestIDs = []string{"2"}
				f.requests["2"] = testRequest("2", entity.RequestStateProcessing, "")
			},
			wantErr: true,
		},
		{
			name: "invalid admission timestamp is unknown",
			configure: func(f *taskFixture) {
				f.activeRequestIDs = []string{"1"}
				f.requests["1"] = testRequest("1", entity.RequestStateProcessing, "")
				log := admissionLog("1")
				log.TimestampMs = 0
				f.logs["1"] = []entity.RequestLog{log}
			},
			wantErr: true,
		},
		{
			name: "future admission timestamp is preserved",
			want: schedulingSnapshot{
				processingRequestCount:    1,
				oldestPendingDispatchAtMs: _sampleTimeMs + 1,
			},
			configure: func(f *taskFixture) {
				f.activeRequestIDs = []string{"2"}
				f.requests["2"] = testRequest("2", entity.RequestStateProcessing, "")
				log := admissionLog("2")
				log.TimestampMs = _sampleTimeMs + 1
				f.logs["2"] = []entity.RequestLog{log}
			},
		},
		{
			name: "future trigger timestamp is preserved",
			want: schedulingSnapshot{
				processingRequestCount: 1,
				runningBuildCount:      1,
				oldestActiveBuildAtMs:  _sampleTimeMs + 1,
			},
			configure: func(f *taskFixture) {
				f.activeRequestIDs = []string{"1"}
				f.requests["1"] = testRequest("1", entity.RequestStateProcessing, "b")
				trigger := buildLog("1", "b", entity.RequestEventBuildTriggered, 0)
				trigger.TimestampMs = _sampleTimeMs + 1
				f.logs["1"] = []entity.RequestLog{admissionLog("1"), trigger}
			},
		},
		{
			name: "future completion timestamp is preserved",
			want: schedulingSnapshot{
				processingRequestCount:        1,
				oldestPendingFinalizationAtMs: _sampleTimeMs + 1,
			},
			configure: func(f *taskFixture) {
				f.activeRequestIDs = []string{"1"}
				f.requests["1"] = testRequest("1", entity.RequestStateProcessing, "b")
				f.logs["1"] = []entity.RequestLog{
					admissionLog("1"),
					buildLog("1", "b", entity.RequestEventBuildTriggered, 120000),
					buildLog("1", "b", entity.RequestEventBuildFinished, -1),
				}
				build := f.builds["b"]
				build.Status = entity.BuildStatusSucceeded
				f.builds["b"] = build
			},
		},
		{
			name: "queue updates do not discard a successful observation",
			configure: func(f *taskFixture) {
				f.activeRequestIDs = []string{"1"}
				f.requests["1"] = testRequest("1", entity.RequestStateAccepted, "")
				f.onRequestRead = func(string) {
					f.queueRow.Version++
					f.queueRow.LastGreenURI = "new-green"
				}
			},
		},
		{
			name: "cross queue request cannot report healthy",
			configure: func(f *taskFixture) {
				f.activeRequestIDs = []string{"1"}
				request := testRequest("1", entity.RequestStateAccepted, "")
				request.Queue = "other"
				f.requests["1"] = request
			},
			wantErr: true,
		},
		{
			name: "completed build awaits terminal request update",
			want: schedulingSnapshot{
				processingRequestCount:        1,
				oldestPendingFinalizationAtMs: _sampleTimeMs - 30000,
			},
			configure: func(f *taskFixture) {
				f.activeRequestIDs = []string{"1"}
				f.requests["1"] = testRequest("1", entity.RequestStateProcessing, "b")
				f.logs["1"] = []entity.RequestLog{admissionLog("1"), buildLog("1", "b", entity.RequestEventBuildTriggered, 120000), buildLog("1", "b", entity.RequestEventBuildFinished, 30000)}
				build := f.builds["b"]
				build.Status = entity.BuildStatusSucceeded
				f.builds["b"] = build
			},
		},
		{
			name: "oldest pending finalization across requests",
			configure: func(f *taskFixture) {
				f.activeRequestIDs = []string{"1", "2"}
				f.requests["1"] = testRequest("1", entity.RequestStateProcessing, "b")
				f.requests["2"] = testRequest("2", entity.RequestStateProcessing, "c")
				f.builds["b"] = entity.Build{ID: "b", RequestID: "1", Status: entity.BuildStatusSucceeded}
				f.builds["c"] = entity.Build{ID: "c", RequestID: "2", Status: entity.BuildStatusFailed}
				f.logs["1"] = []entity.RequestLog{admissionLog("1"), buildLog("1", "b", entity.RequestEventBuildTriggered, 120000), buildLog("1", "b", entity.RequestEventBuildFinished, 30000)}
				f.logs["2"] = []entity.RequestLog{admissionLog("2"), buildLog("2", "c", entity.RequestEventBuildTriggered, 120000), buildLog("2", "c", entity.RequestEventBuildFinished, 60000)}
			},
			want: schedulingSnapshot{processingRequestCount: 2, oldestPendingFinalizationAtMs: _sampleTimeMs - 60000},
		},
		{
			name: "terminal build awaits completion recording",
			want: schedulingSnapshot{
				processingRequestCount:     1,
				unrecordedBuildCompletions: 1,
			},
			configure: func(f *taskFixture) {
				f.activeRequestIDs = []string{"1"}
				f.requests["1"] = testRequest("1", entity.RequestStateProcessing, "b")
				f.logs["1"] = []entity.RequestLog{admissionLog("1"), buildLog("1", "b", entity.RequestEventBuildTriggered, 120000)}
				build := f.builds["b"]
				build.Status = entity.BuildStatusSucceeded
				f.builds["b"] = build
			},
		},
		{
			name: "pagination",
			want: schedulingSnapshot{
				pendingRequestCount: _pageSize + 2,
			},
			configure: func(f *taskFixture) {
				f.requests["2"] = testRequest("2", entity.RequestStateAccepted, "")
				f.activeRequestIDs = []string{"2"}
				for i := 0; i < _pageSize+1; i++ {
					id := fmt.Sprint(100 + i)
					f.activeRequestIDs = append(f.activeRequestIDs, id)
					f.requests[id] = testRequest(id, entity.RequestStateAccepted, "")
				}
				sort.Strings(f.activeRequestIDs)
			},
		},
		{
			name: "large queue is scanned to completion",
			want: schedulingSnapshot{
				pendingRequestCount: 1,
			},
			configure: func(f *taskFixture) {
				f.queueRow.LatestRequestID = "999999"
				f.requests["999999"] = testRequest("999999", entity.RequestStateAccepted, "")
				f.activeRequestIDs = []string{"999999"}

				for i := 0; i < 1500; i++ {
					id := fmt.Sprint(100 + i)
					f.activeRequestIDs = append(f.activeRequestIDs, id)
					f.requests[id] = testRequest(id, entity.RequestStateAccepted, "")
				}
				sort.Strings(f.activeRequestIDs)
			},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := taskFixture{
				queueRow: entity.Queue{
					Name:            "q",
					LatestRequestID: "2",
					Version:         1,
				},
				concurrencyLimit: 1,
				requests:         map[string]entity.Request{"2": testRequest("2", entity.RequestStateSucceeded, "")},
				logs:             map[string][]entity.RequestLog{},
				builds: map[string]entity.Build{
					"b": {
						ID:        "b",
						RequestID: "1",
						Status:    entity.BuildStatusRunning,
					},
				},
			}
			if tt.configure != nil {
				tt.configure(&f)
			}

			c, _ := f.newTask(t)
			got, err := c.collectSnapshot(context.Background(), "q")

			if tt.wantErr {
				require.Error(t, err)
				require.Equal(t, schedulingSnapshot{}, got)
			} else {
				require.NoError(t, err)
				tt.want.inFlightRequestCount = f.queueRow.InFlightCount
				tt.want.concurrencyLimit = f.concurrencyLimit
				require.Equal(t, tt.want, got)
			}

			require.Equal(t, tt.deleted, f.deletedRequestIDs)
		})
	}
}

func TestObserveStopsDuringScanWithoutPublishingPartialSnapshot(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var requestReads []string
	f := taskFixture{
		queueRow: entity.Queue{
			Name:            "q",
			LatestRequestID: "2",
			Version:         1,
		},
		concurrencyLimit: 1,
		activeRequestIDs: []string{"1", "2"},
		requests: map[string]entity.Request{
			"1": testRequest("1", entity.RequestStateAccepted, ""),
			"2": testRequest("2", entity.RequestStateSucceeded, ""),
		},
		onRequestRead: func(requestID string) {
			requestReads = append(requestReads, requestID)
			cancel()
		},
	}
	c, scope := f.newTask(t)

	require.ErrorIs(t, c.Observe(ctx, "q"), context.Canceled)
	require.Equal(t, []string{"1"}, requestReads)
	require.Empty(t, f.deletedRequestIDs)

	gauges := scope.Snapshot().Gauges()
	require.Len(t, gauges, 1)
	require.Zero(t, gauges["stovepipe.schedulingmetrics.snapshot_valid+queue=q"].Value())
}

func TestObserveFailures(t *testing.T) {
	failurePoints := []string{
		"storage resolution",
		"runner resolution",
		"live status",
		"process gate",
		"build gate",
		"config",
		"source resolution",
		"head",
		"queue",
		"index",
		"request",
		"history",
		"build_triggered",
		"build_finished",
		"build",
		"delete",
	}

	for _, failurePoint := range failurePoints {
		t.Run(failurePoint, func(t *testing.T) {
			f := taskFixture{
				queueRow: entity.Queue{
					Name:            "q",
					LatestRequestID: "1",
					Version:         1,
				},
				concurrencyLimit: 1,
				failurePoint:     failurePoint,
				activeRequestIDs: []string{"1"},
				requests:         map[string]entity.Request{"1": testRequest("1", entity.RequestStateProcessing, "b")},
				logs:             map[string][]entity.RequestLog{"1": {admissionLog("1"), buildLog("1", "b", entity.RequestEventBuildTriggered, 120000)}},
				builds: map[string]entity.Build{
					"b": {
						ID:        "b",
						RequestID: "1",
						Status:    entity.BuildStatusRunning,
					},
				},
			}
			if failurePoint == "delete" {
				f.requests["1"] = testRequest("1", entity.RequestStateSucceeded, "")
			}
			if failurePoint == "build gate" {
				f.logs["1"] = []entity.RequestLog{admissionLog("1")}
			}
			if failurePoint == "build_finished" {
				build := f.builds["b"]
				build.Status = entity.BuildStatusSucceeded
				f.builds["b"] = build
				f.logs["1"] = append(f.logs["1"], buildLog("1", "b", entity.RequestEventBuildFinished, 30000))
			}

			c, scope := f.newTask(t)
			err := c.Observe(context.Background(), "q")
			require.Error(t, err)

			gauges := scope.Snapshot().Gauges()
			require.Zero(t, gauges["stovepipe.schedulingmetrics.snapshot_valid+queue=q"].Value())
			require.Len(t, gauges, 1)
		})
	}
}

func TestObserveMetricSnapshots(t *testing.T) {
	f := taskFixture{
		queueRow: entity.Queue{
			Name:            "q",
			LatestRequestID: "1",
			InFlightCount:   1,
			Version:         1,
		},
		concurrencyLimit: 2,
		activeRequestIDs: []string{"1"},
		requests:         map[string]entity.Request{"1": testRequest("1", entity.RequestStateProcessing, "b")},
		logs:             map[string][]entity.RequestLog{"1": {admissionLog("1"), buildLog("1", "b", entity.RequestEventBuildTriggered, 120000)}},
		builds: map[string]entity.Build{
			"b": {
				ID:        "b",
				RequestID: "1",
				Status:    entity.BuildStatusRunning,
			},
		},
	}

	c, scope := f.newTask(t)
	gauge := func(name string) float64 {
		t.Helper()

		value := scope.Snapshot().Gauges()["stovepipe.schedulingmetrics."+name+"+queue=q"]
		require.NotNil(t, value)

		return value.Value()
	}

	require.NoError(t, c.Observe(context.Background(), "q"))
	want := map[string]float64{
		"pending_requests":                              0,
		"process_paused":                                0,
		"processing_requests":                           1,
		"head_pending_ingestion":                        0,
		"oldest_pending_dispatch_timestamp_seconds":     0,
		"oldest_active_build_timestamp_seconds":         float64(_sampleTimeMs-120000) / 1000,
		"oldest_pending_finalization_timestamp_seconds": 0,
		"queued_builds":                                 0,
		"running_builds":                                1,
		"unrecorded_build_completions":                  0,
		"in_flight_requests":                            1,
		"concurrency_limit":                             2,
		"snapshot_valid":                                1,
		"snapshot_timestamp_seconds":                    float64(_sampleTimeMs) / 1000,
	}
	require.Len(t, scope.Snapshot().Gauges(), len(want))
	for name, value := range want {
		require.Equal(t, value, gauge(name), name)
	}

	c.now = func() time.Time { return time.UnixMilli(_sampleTimeMs + 60000) }
	require.NoError(t, c.Observe(context.Background(), "q"))
	require.Equal(t, float64(_sampleTimeMs-120000)/1000, gauge("oldest_active_build_timestamp_seconds"))
	require.Equal(t, float64(_sampleTimeMs+60000)/1000, gauge("snapshot_timestamp_seconds"))

	f.failurePoint = "live status"
	c.now = func() time.Time { return time.UnixMilli(_sampleTimeMs + 120000) }
	require.Error(t, c.Observe(context.Background(), "q"))
	require.Zero(t, gauge("snapshot_valid"))
	require.Equal(t, float64(_sampleTimeMs-120000)/1000, gauge("oldest_active_build_timestamp_seconds"))
	require.Equal(t, float64(_sampleTimeMs+60000)/1000, gauge("snapshot_timestamp_seconds"))

	f.failurePoint = ""
	build := f.builds["b"]
	build.Status = entity.BuildStatusSucceeded
	f.builds["b"] = build
	f.logs["1"] = append(f.logs["1"], buildLog("1", "b", entity.RequestEventBuildFinished, 30000))
	require.NoError(t, c.Observe(context.Background(), "q"))
	require.Equal(t, float64(_sampleTimeMs-30000)/1000, gauge("oldest_pending_finalization_timestamp_seconds"))
	require.Zero(t, gauge("oldest_active_build_timestamp_seconds"))
	require.Zero(t, gauge("running_builds"))

	f.requests["1"] = testRequest("1", entity.RequestStateSucceeded, "b")
	f.queueRow.LatestRequestID = "2"
	f.activeRequestIDs = []string{"1", "2"}
	f.requests["2"] = testRequest("2", entity.RequestStateProcessing, "")
	admission := admissionLog("2")
	admission.TimestampMs = _sampleTimeMs + 90000
	f.logs["2"] = []entity.RequestLog{admission}
	require.NoError(t, c.Observe(context.Background(), "q"))
	require.Equal(t, float64(_sampleTimeMs+90000)/1000, gauge("oldest_pending_dispatch_timestamp_seconds"))
	require.Zero(t, gauge("oldest_pending_finalization_timestamp_seconds"))
	require.Equal(t, float64(1), gauge("processing_requests"))

	f.requests["2"] = testRequest("2", entity.RequestStateFailed, "")
	f.queueRow.InFlightCount = 0
	require.NoError(t, c.Observe(context.Background(), "q"))
	require.Equal(t, float64(1), gauge("snapshot_valid"))
	for _, name := range []string{
		"pending_requests", "process_paused", "processing_requests", "head_pending_ingestion",
		"oldest_pending_dispatch_timestamp_seconds", "oldest_active_build_timestamp_seconds",
		"oldest_pending_finalization_timestamp_seconds", "queued_builds", "running_builds",
		"unrecorded_build_completions", "in_flight_requests",
	} {
		require.Zero(t, gauge(name), name)
	}
	require.Equal(t, float64(_sampleTimeMs+120000)/1000, gauge("snapshot_timestamp_seconds"))

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	require.ErrorIs(t, c.Observe(ctx, "q"), context.Canceled)
	require.Zero(t, gauge("snapshot_valid"))
	require.Equal(t, float64(_sampleTimeMs+120000)/1000, gauge("snapshot_timestamp_seconds"))
}
