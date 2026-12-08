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
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/uber/submitqueue/stovepipe/entity"
	"github.com/uber/submitqueue/stovepipe/extension/storage"
	storagemock "github.com/uber/submitqueue/stovepipe/extension/storage/mock"
	"go.uber.org/mock/gomock"
)

func TestProjectHistoryRecordsEveryRequestAndPreservesOpening(t *testing.T) {
	f := newFixture(t)
	for i, degree := range []float64{0, 0, 0.5, 1, 1, 0, 0, 1} {
		requestID := []string{"10", "11", "12", "13", "14", "15", "16", "17"}[i]
		f.now = int64(i+1) * 1000
		f.request(requestID, entity.RequestStateFailed)
		f.fact(requestID, "p", degree)
		f.complete(requestID)
		recorded := f.observations["p"][requestID]
		require.Equal(t, degree, recorded.Degree)
		require.Equal(t, f.now, recorded.TimestampMs)
		require.Equal(t, entity.ProjectStateSourceFact, recorded.StateSource)
		if i >= 2 && i <= 5 {
			require.Equal(t, "12", recorded.FirstBrokenRequestID)
			require.Equal(t, int64(3000), recorded.BrokenSinceMs)
		} else if i == 7 {
			require.Equal(t, "17", recorded.FirstBrokenRequestID)
		} else {
			require.Empty(t, recorded.FirstBrokenRequestID)
		}
		f.now += 10000
		f.complete(requestID)
		require.Equal(t, recorded, f.observations["p"][requestID])
		require.Equal(t, requestID, f.projects["p"].RequestID)
	}
	require.Len(t, f.observations["p"], 8)
}

func TestProjectHistorySurvivesSummaryAndIndexFailures(t *testing.T) {
	for _, point := range []string{"summary", "index", "ambiguous history create"} {
		t.Run(point, func(t *testing.T) {
			f := newFixture(t)
			f.request("10", entity.RequestStateFailed)
			f.fact("10", "p", 1)
			switch point {
			case "summary":
				f.createSummary.After(f.summaries.EXPECT().Create(gomock.Any(), gomock.Any()).Return(assert.AnError))
			case "index":
				f.createIndex.After(f.broken.EXPECT().Create(gomock.Any(), gomock.Any()).Return(assert.AnError))
			default:
				f.createProjectLog.After(f.projectLogs.EXPECT().Create(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, log entity.ProjectLog) error {
					f.observations[log.Project] = map[string]entity.ProjectLog{log.RequestID: log}
					return assert.AnError
				}))
			}
			_, err := f.deliver(f.controller, "10")
			require.ErrorIs(t, err, assert.AnError)
			recorded := f.observations["p"]["10"]
			require.Equal(t, int64(1000), recorded.TimestampMs)
			f.now = 9000
			f.complete("10")
			require.Equal(t, recorded, f.observations["p"]["10"])
			require.Equal(t, recorded.BrokenSinceMs, f.projects["p"].BrokenSinceMs)
			require.Equal(t, recorded.TimestampMs, f.projects["p"].ChangedAtMs)
			require.Len(t, f.observations["p"], 1)
		})
	}
}

func TestHistoryFailureCannotAdvanceProjectState(t *testing.T) {
	for _, point := range []string{"create", "read duplicate"} {
		t.Run(point, func(t *testing.T) {
			f := newFixture(t)
			f.request("10", entity.RequestStateFailed)
			f.fact("10", "p", 1)
			if point == "create" {
				f.createProjectLog.After(f.projectLogs.EXPECT().Create(gomock.Any(), gomock.Any()).Return(assert.AnError))
			} else {
				f.observations["p"] = map[string]entity.ProjectLog{"10": newProjectLog(entity.ProjectSummary{}, "10", "p", 1, entity.ProjectStateSourceFact, f.now)}
				f.getProjectLog.After(f.projectLogs.EXPECT().Get(gomock.Any(), "p", "10").Return(entity.ProjectLog{}, assert.AnError))
			}
			_, err := f.deliver(f.controller, "10")
			require.ErrorIs(t, err, assert.AnError)
			require.Empty(t, f.projects)
			require.Empty(t, f.index)
			require.Equal(t, "p", f.checkpoint.CursorProject)
			f.complete("10")
			require.Equal(t, 1.0, f.projects["p"].Degree)
			require.Len(t, f.observations["p"], 1)
		})
	}
}

func TestProjectHistoryRecordsInferredRecoveryAndRepositoryAuthority(t *testing.T) {
	for _, kind := range []string{"baseline", "repository", "repository with conflicting fact"} {
		t.Run(kind, func(t *testing.T) {
			f := newFixture(t)
			f.request("10", entity.RequestStateFailed)
			f.fact("10", "p", 1)
			f.complete("10")
			f.now = 2000
			request := f.request("11", entity.RequestStateFailed)
			expectedSource := entity.ProjectStateSourceBaselineUnchanged
			if kind != "baseline" {
				request.State = entity.RequestStateSucceeded
				f.requests[request.ID] = request
				expectedSource = entity.ProjectStateSourceRepositoryGreen
			}
			if kind == "repository with conflicting fact" {
				f.fact("11", "p", 1)
			}
			f.complete("11")
			log := f.observations["p"]["11"]
			require.Zero(t, log.Degree)
			require.Equal(t, "10", log.FirstBrokenRequestID)
			require.Equal(t, int64(1000), log.BrokenSinceMs)
			require.Equal(t, expectedSource, log.StateSource)
			require.Zero(t, f.projects["p"].Degree)
			require.Empty(t, f.projects["p"].FirstBrokenRequestID)
			require.Len(t, f.observations["p"], 2)
		})
	}
}

func TestRecoveryHistoryRequiresExactProjectIdentity(t *testing.T) {
	f := newFixture(t)
	f.request("10", entity.RequestStateFailed)
	f.fact("10", "Foo", 1)
	f.complete("10")

	request := f.request("11", entity.RequestStateFailed)
	f.fact("11", "foo", 1)
	_, err := f.deliver(f.controller, "11")
	require.NoError(t, err)
	require.Equal(t, entity.ProjectTrackingPhaseFinalizing, f.checkpoint.Phase)
	f.checkpoint.CursorProject = "Foo"

	facts := f.store.GetValidationFactStore().(*storagemock.MockValidationFactStore)
	f.getFact.After(facts.EXPECT().Get(gomock.Any(), request.URI, "Foo").Return(f.facts[request.URI]["foo"], nil))
	_, err = f.deliver(f.recovery, "11")
	require.NoError(t, err)
	require.Zero(t, f.projects["Foo"].Degree)
	require.NotContains(t, f.index, "Foo")
	require.Equal(t, entity.ProjectStateSourceBaselineUnchanged, f.observations["Foo"]["11"].StateSource)
	require.Zero(t, f.observations["Foo"]["11"].Degree)
	require.Equal(t, "10", f.observations["Foo"]["11"].FirstBrokenRequestID)
	require.Equal(t, 1.0, f.projects["foo"].Degree)
}

func TestRecoveryRetainsCursorObservationBeforePausedWriter(t *testing.T) {
	f := newFixture(t)
	f.request("10", entity.RequestStateFailed)
	f.fact("10", "p", 1)
	f.createProjectLog.After(f.projectLogs.EXPECT().Create(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, pending entity.ProjectLog) error {
		f.now = 2000
		_, err := f.deliver(f.recovery, "10")
		require.NoError(t, err)
		require.Equal(t, entity.ProjectTrackingPhaseAbandoned, f.checkpoint.Phase)
		require.Equal(t, int64(2000), f.observations["p"]["10"].TimestampMs)
		f.now = 3000
		f.request("11", entity.RequestStateFailed)
		f.fact("11", "p", 0)
		f.complete("11")
		return storage.ErrAlreadyExists
	}))
	_, err := f.deliver(f.controller, "10")
	require.ErrorIs(t, err, storage.ErrVersionMismatch)
	require.Equal(t, int64(2000), f.observations["p"]["10"].BrokenSinceMs)
	require.Len(t, f.observations["p"], 2)
	require.Equal(t, "11", f.projects["p"].RequestID)
	require.Zero(t, f.projects["p"].Degree)
}

func TestRecoveryRepairsLoggedObservationAndDoesNotProcessRemainingProjects(t *testing.T) {
	f := newFixture(t)
	f.request("10", entity.RequestStateFailed)
	f.fact("10", "a", 1)
	f.fact("10", "z", 1)
	f.createSummary.After(f.summaries.EXPECT().Create(gomock.Any(), gomock.Any()).Return(assert.AnError))
	_, err := f.deliver(f.controller, "10")
	require.ErrorIs(t, err, assert.AnError)
	recorded := f.observations["a"]["10"]
	f.now = 9000
	f.getProjectLog.After(f.projectLogs.EXPECT().Get(gomock.Any(), "a", "10").Return(entity.ProjectLog{}, assert.AnError))
	_, err = f.deliver(f.recovery, "10")
	require.ErrorIs(t, err, assert.AnError)
	require.Equal(t, entity.ProjectTrackingPhaseAbandoning, f.checkpoint.Phase)
	_, err = f.deliver(f.recovery, "10")
	require.NoError(t, err)
	require.Equal(t, recorded, f.observations["a"]["10"])
	require.Equal(t, recorded.BrokenSinceMs, f.projects["a"].BrokenSinceMs)
	require.NotContains(t, f.projects, "z")
	require.NotContains(t, f.observations, "z")
	_, err = f.deliver(f.recovery, "10")
	require.NoError(t, err)
	require.Len(t, f.observations["a"], 1)
}

func TestRecoveryCannotFinishBeforeCursorHistoryIsRetained(t *testing.T) {
	f := newFixture(t)
	f.request("10", entity.RequestStateFailed)
	f.fact("10", "p", 1)
	f.checkpoint = entity.ProjectTrackingState{RequestID: "10", CursorProject: "p", Phase: entity.ProjectTrackingPhaseRefreshing, Version: 1}
	f.createProjectLog.After(f.projectLogs.EXPECT().Create(gomock.Any(), gomock.Any()).Return(assert.AnError))
	_, err := f.deliver(f.recovery, "10")
	require.ErrorIs(t, err, assert.AnError)
	require.Equal(t, entity.ProjectTrackingPhaseAbandoning, f.checkpoint.Phase)
	require.Empty(t, f.projects)
	require.Empty(t, f.observations)
	f.request("11", entity.RequestStateFailed)
	held, err := f.deliver(f.controller, "11")
	require.NoError(t, err)
	require.Equal(t, f.config.Stages.ProjectTrack.RecheckDelayMs, held)
	_, err = f.deliver(f.recovery, "10")
	require.NoError(t, err)
	require.Equal(t, f.observations["p"]["10"].Degree, f.projects["p"].Degree)
	require.Equal(t, entity.ProjectTrackingPhaseAbandoned, f.checkpoint.Phase)
}

func TestProjectHistoryRejectsConflictingStoredIdentity(t *testing.T) {
	for _, corrupt := range []string{"project", "request", "degree"} {
		t.Run(corrupt, func(t *testing.T) {
			f := newFixture(t)
			f.request("10", entity.RequestStateFailed)
			f.fact("10", "p", 1)
			log := newProjectLog(entity.ProjectSummary{}, "10", "p", 1, entity.ProjectStateSourceFact, f.now)
			switch corrupt {
			case "project":
				log.Project = "other"
			case "request":
				log.RequestID = "11"
			default:
				log.Degree = 2
			}
			f.observations["p"] = map[string]entity.ProjectLog{"10": log}
			_, err := f.deliver(f.controller, "10")
			require.Error(t, err)
			require.Empty(t, f.projects)
			require.Empty(t, f.index)
		})
	}
}
