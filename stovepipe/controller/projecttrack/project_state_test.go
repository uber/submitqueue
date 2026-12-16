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

package projecttrack

import (
	"context"
	"math"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/uber-go/tally"
	"github.com/uber/submitqueue/stovepipe/entity"
	"github.com/uber/submitqueue/stovepipe/extension/storage"
	storagemock "github.com/uber/submitqueue/stovepipe/extension/storage/mock"
	"go.uber.org/mock/gomock"
)

type projectStateFixture struct {
	createSummary     *gomock.Call
	updateSummary     *gomock.Call
	createIndex       *gomock.Call
	deleteIndex       *gomock.Call
	replaceIndex      *gomock.Call
	updateTracking    *gomock.Call
	createProjectLog  *gomock.Call
	getProjectLog     *gomock.Call
	getRequestSummary *gomock.Call

	projectLogs        *storagemock.MockProjectLogStore
	requestSummaries   *storagemock.MockRequestSummaryStore
	acceptanceEntries  map[entity.ProjectLogByAcceptance]bool
	acceptanceFailures map[string]error
	observations       map[string]map[int64]entity.ProjectLog
	controller         *Controller
	t                  *testing.T
	mocks              *gomock.Controller
	store              *storagemock.MockStorage
	tracking           *storagemock.MockProjectTrackingStore
	summaries          *storagemock.MockProjectSummaryStore
	broken             *storagemock.MockBrokenProjectStore
	checkpoint         entity.ProjectTrackingState
	projects           map[string]entity.ProjectSummary
	index              map[string]entity.BrokenProject
	now                int64
}

func newProjectStateFixture(t *testing.T) *projectStateFixture {
	t.Helper()
	f := &projectStateFixture{
		t: t, mocks: gomock.NewController(t), now: 1000,
		projects:     map[string]entity.ProjectSummary{},
		index:        map[string]entity.BrokenProject{},
		observations: map[string]map[int64]entity.ProjectLog{},
	}
	f.controller = &Controller{scope: tally.NoopScope, nowMs: func() int64 { return f.now }}
	f.store = storagemock.NewMockStorage(f.mocks)
	f.tracking = storagemock.NewMockProjectTrackingStore(f.mocks)
	f.summaries = storagemock.NewMockProjectSummaryStore(f.mocks)
	f.broken = storagemock.NewMockBrokenProjectStore(f.mocks)
	f.projectLogs = storagemock.NewMockProjectLogStore(f.mocks)
	f.requestSummaries = storagemock.NewMockRequestSummaryStore(f.mocks)
	acceptanceStore := storagemock.NewMockProjectLogByAcceptanceStore(f.mocks)
	f.acceptanceEntries = make(map[entity.ProjectLogByAcceptance]bool)
	f.acceptanceFailures = make(map[string]error)
	f.store.EXPECT().GetRequestSummaryStore().Return(f.requestSummaries).AnyTimes()
	f.store.EXPECT().GetProjectLogByAcceptanceStore().Return(acceptanceStore).AnyTimes()
	f.getRequestSummary = f.requestSummaries.EXPECT().Get(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, id int64) (entity.RequestSummary, error) {
		return entity.RequestSummary{RequestID: id, AcceptedAtMs: 100}, nil
	}).AnyTimes()
	acceptanceStore.EXPECT().Create(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, entry entity.ProjectLogByAcceptance) error {
		if err := f.acceptanceFailures[entry.Project]; err != nil {
			return err
		}
		if entry.Project != "" {
			require.Contains(t, f.observations[entry.Project], entry.RequestID)
		}
		if f.acceptanceEntries[entry] {
			return storage.ErrAlreadyExists
		}
		f.acceptanceEntries[entry] = true
		return nil
	}).AnyTimes()
	f.store.EXPECT().GetProjectLogStore().Return(f.projectLogs).AnyTimes()
	f.createProjectLog = f.projectLogs.EXPECT().Create(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, log entity.ProjectLog) error {
		if _, exists := f.observations[log.Project][log.RequestID]; exists {
			return storage.ErrAlreadyExists
		}
		require.NoError(t, log.Validate())
		if f.observations[log.Project] == nil {
			f.observations[log.Project] = map[int64]entity.ProjectLog{}
		}
		f.observations[log.Project][log.RequestID] = log
		return nil
	}).AnyTimes()
	f.getProjectLog = f.projectLogs.EXPECT().Get(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, project string, requestID int64) (entity.ProjectLog, error) {
		if log, exists := f.observations[project][requestID]; exists {
			return log, nil
		}
		return entity.ProjectLog{}, storage.ErrNotFound
	}).AnyTimes()
	f.store.EXPECT().GetProjectTrackingStore().Return(f.tracking).AnyTimes()
	f.store.EXPECT().GetProjectSummaryStore().Return(f.summaries).AnyTimes()
	f.store.EXPECT().GetBrokenProjectStore().Return(f.broken).AnyTimes()
	f.tracking.EXPECT().Get(gomock.Any()).DoAndReturn(func(context.Context) (entity.ProjectTrackingState, error) {
		if f.checkpoint.Version == 0 {
			return entity.ProjectTrackingState{}, storage.ErrNotFound
		}
		return f.checkpoint, nil
	}).AnyTimes()
	f.tracking.EXPECT().Create(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, s entity.ProjectTrackingState) error {
		if f.checkpoint.Version != 0 {
			return storage.ErrAlreadyExists
		}
		require.NoError(t, s.Validate())
		f.checkpoint = s
		return nil
	}).AnyTimes()
	f.updateTracking = f.tracking.EXPECT().Update(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, s entity.ProjectTrackingState, old, next int32) error {
		if f.checkpoint.Version != old {
			return storage.ErrVersionMismatch
		}
		s.Version = next
		require.NoError(t, s.Validate())
		f.checkpoint = s
		return nil
	}).AnyTimes()
	f.summaries.EXPECT().Get(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, p string) (entity.ProjectSummary, error) {
		s, ok := f.projects[p]
		if !ok {
			return entity.ProjectSummary{}, storage.ErrNotFound
		}
		return s, nil
	}).AnyTimes()
	f.createSummary = f.summaries.EXPECT().Create(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, s entity.ProjectSummary) error {
		if _, ok := f.projects[s.Project]; ok {
			return storage.ErrAlreadyExists
		}
		require.NoError(t, s.Validate())
		f.projects[s.Project] = s
		return nil
	}).AnyTimes()
	f.updateSummary = f.summaries.EXPECT().Update(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, s entity.ProjectSummary, old, next int32) error {
		if f.projects[s.Project].Version != old {
			return storage.ErrVersionMismatch
		}
		s.Version = next
		require.NoError(t, s.Validate())
		f.projects[s.Project] = s
		return nil
	}).AnyTimes()
	f.broken.EXPECT().Get(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, p string) (entity.BrokenProject, error) {
		e, ok := f.index[p]
		if !ok {
			return entity.BrokenProject{}, storage.ErrNotFound
		}
		return e, nil
	}).AnyTimes()
	f.createIndex = f.broken.EXPECT().Create(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, e entity.BrokenProject) error {
		if _, ok := f.index[e.Project]; ok {
			return storage.ErrAlreadyExists
		}
		f.index[e.Project] = e
		return nil
	}).AnyTimes()
	f.replaceIndex = f.broken.EXPECT().Replace(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, e entity.BrokenProject, opening int64) (bool, error) {
		old, ok := f.index[e.Project]
		if !ok || old.FirstBrokenRequestID != opening || old == e {
			return false, nil
		}
		f.index[e.Project] = e
		return true, nil
	}).AnyTimes()
	f.deleteIndex = f.broken.EXPECT().Delete(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, e entity.BrokenProject) (bool, error) {
		old, ok := f.index[e.Project]
		if !ok || old != e {
			return false, nil
		}
		delete(f.index, e.Project)
		return true, nil
	}).AnyTimes()
	return f
}

func TestProjectStateTransitions(t *testing.T) {
	f := newProjectStateFixture(t)
	f.checkpoint = entity.ProjectTrackingState{Phase: entity.ProjectTrackingPhaseRefreshing, Version: 1}
	for i, result := range []struct {
		name        string
		requestID   int64
		degree      float64
		changedAtMs int64
		firstBroken int64
		brokenSince int64
	}{
		{"initial green", 10, 0, 1000, 0, 0},
		{"first broken", 11, 0.5, 2000, 11, 2000},
		{"changed degree", 12, 0.75, 3000, 11, 2000},
		{"same degree", 13, 0.75, 3000, 11, 2000},
		{"recovered", 14, 0, 5000, 0, 0},
		{"broken again", 15, 1, 6000, 15, 6000},
	} {
		t.Run(result.name, func(t *testing.T) {
			f.checkpoint.RequestID = result.requestID
			f.now = int64(i+1) * 1000
			_, err := f.controller.updateProjectState(context.Background(), f.store, f.checkpoint, "p", result.degree, "project_fact")
			require.NoError(t, err)
			expected := entity.ProjectSummary{
				Project: "p", Degree: result.degree, RequestID: result.requestID,
				ChangedAtMs: result.changedAtMs, FirstBrokenRequestID: result.firstBroken,
				BrokenSinceMs: result.brokenSince, Version: int32(i + 1),
			}
			require.Equal(t, expected, f.projects["p"])
			if result.degree == 0 {
				require.Empty(t, f.index)
			} else {
				require.Equal(t, entity.BrokenProject{Project: "p", FirstBrokenRequestID: result.firstBroken}, f.index["p"])
			}

			f.now = 10000
			_, err = f.controller.updateProjectState(context.Background(), f.store, f.checkpoint, "p", result.degree, "project_fact")
			require.NoError(t, err)
			require.Equal(t, expected, f.projects["p"])
		})
	}
}

func TestProjectStateRetriesRepairIndex(t *testing.T) {
	for _, operation := range []string{"summary create", "index create", "index delete", "index replace"} {
		t.Run(operation, func(t *testing.T) {
			f := newProjectStateFixture(t)
			f.checkpoint = entity.ProjectTrackingState{RequestID: int64(10), Phase: entity.ProjectTrackingPhaseRefreshing, Version: 1}
			degree := 1.0
			if operation == "index delete" {
				f.projects["p"] = entity.ProjectSummary{
					Project: "p", Degree: 1, RequestID: int64(9), ChangedAtMs: 100,
					FirstBrokenRequestID: int64(9), BrokenSinceMs: 100, Version: 1,
				}
				f.index["p"] = entity.BrokenProject{Project: "p", FirstBrokenRequestID: int64(9)}
				degree = 0
			}
			switch operation {
			case "summary create":
				f.createSummary.After(f.summaries.EXPECT().Create(gomock.Any(), gomock.Any()).Return(assert.AnError))
			case "index create":
				f.createIndex.After(f.broken.EXPECT().Create(gomock.Any(), gomock.Any()).Return(assert.AnError))
			case "index delete":
				f.deleteIndex.After(f.broken.EXPECT().Delete(gomock.Any(), gomock.Any()).Return(false, assert.AnError))
			case "index replace":
				f.index["p"] = entity.BrokenProject{Project: "p", FirstBrokenRequestID: int64(1)}
				f.replaceIndex.After(f.broken.EXPECT().Replace(gomock.Any(), gomock.Any(), int64(1)).Return(false, assert.AnError))
			}
			f.now = 1000
			_, err := f.controller.updateProjectState(context.Background(), f.store, f.checkpoint, "p", degree, "project_fact")
			require.ErrorIs(t, err, assert.AnError)
			require.Equal(t, "p", f.checkpoint.CursorProject)
			before := f.projects["p"]

			f.now = 2000
			_, err = f.controller.updateProjectState(context.Background(), f.store, f.checkpoint, "p", degree, "project_fact")
			require.NoError(t, err)
			if before.Version != 0 {
				require.Equal(t, before, f.projects["p"])
			}
			if degree == 0 {
				require.Empty(t, f.index)
			} else {
				require.Equal(t, int64(10), f.index["p"].FirstBrokenRequestID)
			}
		})
	}
}

func TestProjectStateRejectsStaleWrites(t *testing.T) {
	for _, scenario := range []string{"newer summary", "exhausted summary", "exhausted checkpoint", "checkpoint changed"} {
		t.Run(scenario, func(t *testing.T) {
			f := newProjectStateFixture(t)
			f.checkpoint = entity.ProjectTrackingState{RequestID: int64(10), Phase: entity.ProjectTrackingPhaseRefreshing, Version: 1}
			switch scenario {
			case "newer summary":
				f.projects["p"] = entity.ProjectSummary{Project: "p", RequestID: int64(11), ChangedAtMs: 100, Version: 1}
			case "exhausted summary":
				f.projects["p"] = entity.ProjectSummary{Project: "p", RequestID: int64(9), ChangedAtMs: 100, Version: math.MaxInt32}
			case "exhausted checkpoint":
				f.checkpoint.Version = math.MaxInt32
			case "checkpoint changed":
				f.updateTracking.After(f.tracking.EXPECT().Update(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(storage.ErrVersionMismatch))
			}
			before := f.projects["p"]
			f.now = 1000
			_, err := f.controller.updateProjectState(context.Background(), f.store, f.checkpoint, "p", 1, "project_fact")
			require.Error(t, err)
			require.Equal(t, before, f.projects["p"])
			require.Empty(t, f.index)
			require.Empty(t, f.observations)
		})
	}
}

func TestFinalizationRemovesOrphanWithoutCreatingSummary(t *testing.T) {
	f := newProjectStateFixture(t)
	f.checkpoint = entity.ProjectTrackingState{RequestID: int64(10), Phase: entity.ProjectTrackingPhaseFinalizing, Version: 1}
	f.index["p"] = entity.BrokenProject{Project: "p", FirstBrokenRequestID: int64(9)}
	f.now = 1000
	_, err := f.controller.updateProjectState(context.Background(), f.store, f.checkpoint, "p", 0, "project_fact")
	require.NoError(t, err)
	require.Empty(t, f.projects)
	require.Empty(t, f.observations)
	require.Empty(t, f.index)
}

func TestBrokenProjectIndexMatchesSummary(t *testing.T) {
	for _, scenario := range []struct {
		name          string
		summaryExists bool
		degree        float64
		indexOpening  int64
		wantOpening   int64
	}{
		{"both missing", false, 0, 0, 0},
		{"orphan entry", false, 0, 9, 0},
		{"green without entry", true, 0, 0, 0},
		{"green with old entry", true, 0, 9, 0},
		{"green with same request entry", true, 0, 10, 0},
		{"green with newer entry", true, 0, 11, 11},
		{"broken without entry", true, 1, 0, 9},
		{"broken with old entry", true, 1, 8, 9},
		{"broken with matching entry", true, 1, 9, 9},
		{"broken with newer entry", true, 1, 11, 11},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			f := newProjectStateFixture(t)
			if scenario.summaryExists {
				summary := entity.ProjectSummary{Project: "p", RequestID: int64(10), Degree: scenario.degree, ChangedAtMs: 100, Version: 1}
				if scenario.degree != 0 {
					summary.FirstBrokenRequestID, summary.BrokenSinceMs = 9, 100
				}
				f.projects["p"] = summary
			}
			if scenario.indexOpening != 0 {
				f.index["p"] = entity.BrokenProject{Project: "p", FirstBrokenRequestID: scenario.indexOpening}
			}
			require.NoError(t, updateBrokenProjectIndex(context.Background(), f.store, "p"))
			if scenario.wantOpening == 0 {
				require.Empty(t, f.index)
			} else {
				require.Equal(t, entity.BrokenProject{Project: "p", FirstBrokenRequestID: scenario.wantOpening}, f.index["p"])
			}
		})
	}
}
