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

package trackingprogress

import (
	"context"
	"fmt"
	"sort"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/uber/submitqueue/stovepipe/core/requestlog"
	"github.com/uber/submitqueue/stovepipe/entity"
	"github.com/uber/submitqueue/stovepipe/extension/storage"
	storagemock "github.com/uber/submitqueue/stovepipe/extension/storage/mock"
	"go.uber.org/mock/gomock"
)

func TestCheckpointHasProcessed(t *testing.T) {
	for _, tt := range []struct {
		name       string
		checkpoint Checkpoint
		requestID  string
		want       bool
	}{
		{"not started", Checkpoint{}, "2", false},
		{"current pending", Checkpoint{RequestID: "2"}, "2", false},
		{"current finished", Checkpoint{RequestID: "2", Finished: true}, "2", true},
		{"older than active checkpoint", Checkpoint{RequestID: "10"}, "9", true},
		{"newer than checkpoint", Checkpoint{RequestID: "9", Finished: true}, "10", false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got, err := tt.checkpoint.HasProcessed(tt.requestID)
			require.NoError(t, err)
			require.Equal(t, tt.want, got)
		})
	}
}

func TestReadTrackingCheckpoints(t *testing.T) {
	for _, phase := range []entity.IssueTrackingPhase{
		entity.IssueTrackingPhaseRefreshing, entity.IssueTrackingPhaseRefreshed,
		entity.IssueTrackingPhaseFinalizing, entity.IssueTrackingPhaseAbandoning,
		entity.IssueTrackingPhaseFinalized, entity.IssueTrackingPhaseAbandoned,
	} {
		t.Run("issue "+string(phase), func(t *testing.T) {
			ctrl := gomock.NewController(t)
			store := storagemock.NewMockStorage(ctrl)
			tracking := storagemock.NewMockIssueTrackingStore(ctrl)
			store.EXPECT().GetIssueTrackingStore().Return(tracking)
			tracking.EXPECT().Get(gomock.Any()).Return(entity.IssueTrackingState{
				RequestID: "10", BuildID: "b", NotificationID: "job", Phase: phase, Version: 1,
				Finalize: phase == entity.IssueTrackingPhaseFinalizing || phase == entity.IssueTrackingPhaseFinalized,
			}, nil)
			got, err := ReadIssueCheckpoint(context.Background(), store)
			require.NoError(t, err)
			require.Equal(t, Checkpoint{RequestID: "10",
				Finished: phase == entity.IssueTrackingPhaseFinalized || phase == entity.IssueTrackingPhaseAbandoned}, got)
		})
	}
	for _, phase := range []entity.ProjectTrackingPhase{
		entity.ProjectTrackingPhaseRefreshing, entity.ProjectTrackingPhaseFinalizing,
		entity.ProjectTrackingPhaseAbandoning, entity.ProjectTrackingPhaseFinalized, entity.ProjectTrackingPhaseAbandoned,
	} {
		t.Run("project "+string(phase), func(t *testing.T) {
			ctrl := gomock.NewController(t)
			store := storagemock.NewMockStorage(ctrl)
			tracking := storagemock.NewMockProjectTrackingStore(ctrl)
			store.EXPECT().GetProjectTrackingStore().Return(tracking)
			tracking.EXPECT().Get(gomock.Any()).Return(entity.ProjectTrackingState{RequestID: "10", Phase: phase, Version: 1}, nil)
			got, err := ReadProjectCheckpoint(context.Background(), store)
			require.NoError(t, err)
			require.Equal(t, Checkpoint{RequestID: "10",
				Finished: phase == entity.ProjectTrackingPhaseFinalized || phase == entity.ProjectTrackingPhaseAbandoned}, got)
		})
	}
}

type pendingFixture struct {
	store    *storagemock.MockStorage
	requests map[string]entity.Request
	logs     map[string]entity.RequestLog
	failAt   string
}

func newPendingFixture(t *testing.T) *pendingFixture {
	t.Helper()
	ctrl := gomock.NewController(t)
	f := &pendingFixture{
		store: storagemock.NewMockStorage(ctrl), requests: map[string]entity.Request{}, logs: map[string]entity.RequestLog{},
	}
	active := storagemock.NewMockActiveRequestStore(ctrl)
	requests := storagemock.NewMockRequestStore(ctrl)
	logs := storagemock.NewMockRequestLogStore(ctrl)
	f.store.EXPECT().GetActiveRequestStore().Return(active).AnyTimes()
	f.store.EXPECT().GetRequestStore().Return(requests).AnyTimes()
	f.store.EXPECT().GetRequestLogStore().Return(logs).AnyTimes()
	active.EXPECT().List(gomock.Any(), gomock.Any(), _requestPageSize).DoAndReturn(
		func(_ context.Context, after string, limit int) ([]string, error) {
			if f.failAt == "index" {
				return nil, storage.ErrVersionMismatch
			}
			var ids []string
			for id := range f.requests {
				if id > after {
					ids = append(ids, id)
				}
			}
			sort.Strings(ids)
			return ids[:min(len(ids), limit)], nil
		}).AnyTimes()
	requests.EXPECT().Get(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, id string) (entity.Request, error) {
			if f.failAt == "request" {
				return entity.Request{}, storage.ErrVersionMismatch
			}
			return f.requests[id], nil
		}).AnyTimes()
	logs.EXPECT().Get(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, requestID, logID string) (entity.RequestLog, error) {
			if f.failAt == "analysis" {
				return entity.RequestLog{}, storage.ErrVersionMismatch
			}
			log, ok := f.logs[requestID+":"+logID]
			if !ok {
				return entity.RequestLog{}, storage.ErrNotFound
			}
			return log, nil
		}).AnyTimes()
	return f
}

func (f *pendingFixture) add(id string, state entity.RequestState, event entity.RequestEvent, completedAt int64) {
	request := entity.Request{ID: id, Queue: "q", State: state, TerminalBuildID: "build/" + id}
	f.requests[id] = request
	if completedAt != 0 {
		log := requestlog.NewRequestEventLog(request, event, request.TerminalBuildID, nil)
		log.TimestampMs = completedAt
		f.logs[id+":"+log.ID] = log
	}
}

func TestPendingAnalysis(t *testing.T) {
	for _, event := range []entity.RequestEvent{entity.RequestEventBuildAnalysisCompleted, entity.RequestEventProjectAnalysisCompleted} {
		t.Run(string(event), func(t *testing.T) {
			f := newPendingFixture(t)
			f.add("1", entity.RequestStateFailed, event, 100)
			f.add("2", entity.RequestStateFailed, event, 300)
			f.add("3", entity.RequestStateSucceeded, event, 200)
			f.add("4", entity.RequestStateProcessing, event, 50)
			f.add("5", entity.RequestStateFailed, event, 0)
			oldest, err := oldestPendingAnalysis(context.Background(), f.store, "q", Checkpoint{}, event)
			require.NoError(t, err)
			require.EqualValues(t, 100, oldest, "a tracker that never started still has pending work")
			oldest, err = oldestPendingAnalysis(context.Background(), f.store, "q",
				Checkpoint{RequestID: "1", Finished: true}, event)
			require.NoError(t, err)
			require.EqualValues(t, 200, oldest, "analysis completion order can differ from request order")
			oldest, err = oldestPendingAnalysis(context.Background(), f.store, "q",
				Checkpoint{RequestID: "3", Finished: true}, event)
			require.NoError(t, err)
			require.Zero(t, oldest, "running builds and unfinished analysis must not look stalled")
		})
	}
}

func TestPendingAnalysisPagination(t *testing.T) {
	f := newPendingFixture(t)
	for i := range _requestPageSize + 1 {
		f.add(fmt.Sprintf("%04d", i+1000), entity.RequestStateFailed, entity.RequestEventProjectAnalysisCompleted, int64(1000-i))
	}
	oldest, err := oldestPendingAnalysis(context.Background(), f.store, "q", Checkpoint{}, entity.RequestEventProjectAnalysisCompleted)
	require.NoError(t, err)
	require.EqualValues(t, 900, oldest)
}

func TestPendingAnalysisFailures(t *testing.T) {
	for _, failAt := range []string{"index", "request", "analysis"} {
		t.Run(failAt, func(t *testing.T) {
			f := newPendingFixture(t)
			f.add("1", entity.RequestStateFailed, entity.RequestEventProjectAnalysisCompleted, 100)
			f.failAt = failAt
			_, err := oldestPendingAnalysis(context.Background(), f.store, "q", Checkpoint{}, entity.RequestEventProjectAnalysisCompleted)
			require.ErrorIs(t, err, storage.ErrVersionMismatch)
		})
	}
}

func TestCancelledProjectAnalysisIsNotPending(t *testing.T) {
	f := newPendingFixture(t)
	f.add("1", entity.RequestStateCancelled, entity.RequestEventProjectAnalysisCompleted, 100)
	oldest, err := oldestPendingAnalysis(context.Background(), f.store, "q", Checkpoint{}, entity.RequestEventProjectAnalysisCompleted)
	require.NoError(t, err)
	require.Zero(t, oldest)
}

func TestPendingAnalysisCancellation(t *testing.T) {
	ctrl := gomock.NewController(t)
	store := storagemock.NewMockStorage(ctrl)
	active := storagemock.NewMockActiveRequestStore(ctrl)
	store.EXPECT().GetActiveRequestStore().Return(active)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	active.EXPECT().List(gomock.Any(), "", _requestPageSize).DoAndReturn(
		func(context.Context, string, int) ([]string, error) {
			cancel()
			return nil, nil
		})
	_, err := oldestPendingAnalysis(ctx, store, "q", Checkpoint{}, entity.RequestEventProjectAnalysisCompleted)
	require.ErrorIs(t, err, context.Canceled)
}
