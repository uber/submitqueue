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
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/uber/submitqueue/stovepipe/core/requestlog"
	"github.com/uber/submitqueue/stovepipe/entity"
	"github.com/uber/submitqueue/stovepipe/extension/storage"
	storagemock "github.com/uber/submitqueue/stovepipe/extension/storage/mock"
	"go.uber.org/mock/gomock"
)

func TestAbandonmentPreservesAcceptedStateAndRepairsIndex(t *testing.T) {
	f := newFixture(t)
	f.request("10", entity.RequestStateFailed)
	f.fact("10", "a", 1)
	f.fact("10", "z", 1)
	f.createIndex.After(f.broken.EXPECT().Create(gomock.Any(), gomock.Any()).Return(assert.AnError))
	_, err := f.deliver(f.controller, "10")
	require.ErrorIs(t, err, assert.AnError)
	accepted := f.projects["a"]
	held, err := f.deliver(f.recovery, "10")
	require.NoError(t, err)
	require.Equal(t, int64(-1), held)
	require.Equal(t, entity.ProjectTrackingPhaseAbandoned, f.checkpoint.Phase)
	accepted.Version++
	require.Equal(t, accepted, f.projects["a"])
	require.Equal(t, "10", f.index["a"].FirstBrokenRequestID)
	require.NotContains(t, f.projects, "z")
	held, err = f.deliver(f.controller, "10")
	require.NoError(t, err)
	require.Equal(t, int64(-1), held)
}

func TestRecoveryDoesNotCreateSummaryFromAliasedFact(t *testing.T) {
	f := newFixture(t)
	f.index["Foo"] = entity.BrokenProject{Project: "Foo", FirstBrokenRequestID: "9"}
	request := f.request("10", entity.RequestStateFailed)
	f.fact("10", "foo", 1)
	_, err := f.deliver(f.controller, "10")
	require.NoError(t, err)
	require.Equal(t, entity.ProjectTrackingPhaseFinalizing, f.checkpoint.Phase)
	f.checkpoint.CursorProject = "Foo"
	previous := f.projects["foo"]

	facts := f.store.GetValidationFactStore().(*storagemock.MockValidationFactStore)
	f.getFact.After(facts.EXPECT().Get(gomock.Any(), request.URI, "Foo").Return(f.facts[request.URI]["foo"], nil))
	_, err = f.deliver(f.recovery, "10")
	require.NoError(t, err)
	require.NotContains(t, f.projects, "Foo")
	require.Equal(t, previous, f.projects["foo"])
	require.NotContains(t, f.index, "Foo")
	require.Contains(t, f.index, "foo")
	require.Equal(t, entity.ProjectTrackingPhaseAbandoned, f.checkpoint.Phase)
}

func TestRecoveryFencesPausedSummaryWrites(t *testing.T) {
	for _, existing := range []bool{false, true} {
		t.Run(map[bool]string{false: "create", true: "update"}[existing], func(t *testing.T) {
			f := newFixture(t)
			if existing {
				f.request("9", entity.RequestStateFailed)
				f.fact("9", "p", 0)
				f.complete("9")
			}
			f.request("10", entity.RequestStateFailed)
			f.fact("10", "p", 1)
			var stale entity.ProjectSummary
			if existing {
				f.updateSummary.After(f.summaries.EXPECT().Update(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, s entity.ProjectSummary, old, next int32) error {
					stale = s
					_, err := f.deliver(f.recovery, "10")
					require.NoError(t, err)
					require.NotEqual(t, old, f.projects[s.Project].Version)
					return storage.ErrVersionMismatch
				}))
			} else {
				f.createSummary.After(f.summaries.EXPECT().Create(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, s entity.ProjectSummary) error {
					stale = s
					_, err := f.deliver(f.recovery, "10")
					require.NoError(t, err)
					require.Contains(t, f.projects, s.Project)
					return storage.ErrAlreadyExists
				}))
			}
			_, err := f.deliver(f.controller, "10")
			require.ErrorIs(t, err, storage.ErrVersionMismatch)
			require.Equal(t, entity.ProjectTrackingPhaseAbandoned, f.checkpoint.Phase)
			require.NotEmpty(t, stale.Project)
			f.request("11", entity.RequestStateFailed)
			f.fact("11", "p", 0)
			f.complete("11")
			require.Zero(t, f.projects["p"].Degree)
			require.Equal(t, "11", f.projects["p"].RequestID)
			require.Empty(t, f.index)
		})
	}
}

func TestPausedWorkerCannotCheckpointAfterRecovery(t *testing.T) {
	f := newFixture(t)
	f.request("10", entity.RequestStateFailed)
	f.fact("10", "p", 1)
	f.checkpoint = entity.ProjectTrackingState{RequestID: "10", Phase: entity.ProjectTrackingPhaseRefreshing, Version: 1}
	f.updateTracking.After(f.tracking.EXPECT().Update(gomock.Any(), gomock.Any(), int32(1), int32(2)).DoAndReturn(func(_ context.Context, _ entity.ProjectTrackingState, _, _ int32) error {
		_, err := f.deliver(f.recovery, "10")
		require.NoError(t, err)
		return storage.ErrVersionMismatch
	}))
	_, err := f.deliver(f.controller, "10")
	require.ErrorIs(t, err, storage.ErrVersionMismatch)
	require.Empty(t, f.projects)
	require.Empty(t, f.index)
	require.Equal(t, entity.ProjectTrackingPhaseAbandoned, f.checkpoint.Phase)
}

func TestRecoveryFailureKeepsLaterRequestsWaiting(t *testing.T) {
	f := newFixture(t)
	f.request("10", entity.RequestStateFailed)
	f.fact("10", "p", 1)
	f.createIndex.After(f.broken.EXPECT().Create(gomock.Any(), gomock.Any()).Return(assert.AnError))
	_, err := f.deliver(f.controller, "10")
	require.Error(t, err)
	f.updateSummary.After(f.summaries.EXPECT().Update(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(assert.AnError))
	_, err = f.deliver(f.recovery, "10")
	require.ErrorIs(t, err, assert.AnError)
	require.Equal(t, entity.ProjectTrackingPhaseAbandoning, f.checkpoint.Phase)
	f.request("11", entity.RequestStateFailed)
	held, err := f.deliver(f.controller, "11")
	require.NoError(t, err)
	require.Equal(t, f.config.Stages.ProjectTrack.RecheckDelayMs, held)
	_, err = f.deliver(f.recovery, "10")
	require.NoError(t, err)
	f.complete("11")
}

func TestRecoveryAbandonsEarlierCheckpointBeforeItsOwnRequest(t *testing.T) {
	f := newFixture(t)
	f.request("10", entity.RequestStateFailed)
	f.fact("10", "p", 1)
	f.createIndex.After(f.broken.EXPECT().Create(gomock.Any(), gomock.Any()).Return(assert.AnError))
	_, err := f.deliver(f.controller, "10")
	require.Error(t, err)
	f.request("11", entity.RequestStateFailed)
	held, err := f.deliver(f.recovery, "11")
	require.NoError(t, err)
	require.Zero(t, held)
	require.Equal(t, "10", f.checkpoint.RequestID)
	held, err = f.deliver(f.recovery, "11")
	require.NoError(t, err)
	require.Equal(t, int64(-1), held)
	require.Equal(t, "11", f.checkpoint.RequestID)
	before := f.checkpoint
	_, err = f.deliver(f.recovery, "10")
	require.NoError(t, err)
	require.Equal(t, before, f.checkpoint)
}

func TestPausedIndexWriterCannotReplaceNewerBreakage(t *testing.T) {
	for _, operation := range []string{"create", "delete", "replace"} {
		t.Run(operation, func(t *testing.T) {
			f := newFixture(t)
			if operation == "delete" {
				f.request("9", entity.RequestStateFailed)
				f.fact("9", "p", 1)
				f.complete("9")
			}
			f.request("10", entity.RequestStateFailed)
			degree := 1.0
			if operation == "delete" {
				degree = 0
			}
			f.fact("10", "p", degree)
			advance := func() {
				_, err := f.deliver(f.recovery, "10")
				require.NoError(t, err)
				f.request("11", entity.RequestStateFailed)
				f.fact("11", "p", 0)
				f.complete("11")
				f.request("12", entity.RequestStateFailed)
				f.fact("12", "p", 1)
				f.complete("12")
			}
			switch operation {
			case "create":
				f.createIndex.After(f.broken.EXPECT().Create(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, entry entity.BrokenProject) error {
					advance()
					require.NotEqual(t, entry, f.index["p"])
					return storage.ErrAlreadyExists
				}))
			case "delete":
				f.deleteIndex.After(f.broken.EXPECT().Delete(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, entry entity.BrokenProject) (bool, error) {
					advance()
					require.NotEqual(t, entry, f.index["p"])
					return false, nil
				}))
			case "replace":
				f.index["p"] = entity.BrokenProject{Project: "p", FirstBrokenRequestID: "1"}
				f.replaceIndex.After(f.broken.EXPECT().Replace(gomock.Any(), gomock.Any(), "1").DoAndReturn(func(_ context.Context, _ entity.BrokenProject, opening string) (bool, error) {
					advance()
					require.NotEqual(t, opening, f.index["p"].FirstBrokenRequestID)
					return false, nil
				}))
			}
			_, err := f.deliver(f.controller, "10")
			require.ErrorIs(t, err, storage.ErrVersionMismatch)
			require.Equal(t, "12", f.projects["p"].RequestID)
			require.Equal(t, "12", f.index["p"].FirstBrokenRequestID)
			require.Equal(t, entity.ProjectTrackingPhaseFinalized, f.checkpoint.Phase)
		})
	}
}

func TestNextComparisonRecoversAfterAbandonedAnalysis(t *testing.T) {
	f := newFixture(t)
	f.request("10", entity.RequestStateFailed)
	f.fact("10", "p", 1)
	f.complete("10")

	abandoned := f.request("11", entity.RequestStateFailed)
	f.fact("11", "p", 0)
	completion := requestlog.NewRequestEventLog(abandoned, entity.RequestEventProjectAnalysisCompleted, abandoned.TerminalBuildID, nil)
	delete(f.logs, abandoned.ID+":"+completion.ID)
	log := requestlog.NewRequestEventLog(abandoned, entity.RequestEventProjectAnalysisAbandoned, "projects", nil)
	f.logs[abandoned.ID+":"+log.ID] = log
	_, err := f.deliver(f.controller, "11")
	require.Error(t, err)
	_, err = f.deliver(f.recovery, "11")
	require.NoError(t, err)
	require.Equal(t, entity.ProjectTrackingPhaseAbandoned, f.checkpoint.Phase)
	require.Equal(t, "10", f.projects["p"].RequestID)
	require.Equal(t, 1.0, f.projects["p"].Degree)

	f.now = 2000
	f.request("12", entity.RequestStateFailed)
	f.fact("12", "q", 1)
	f.complete("12")
	require.Equal(t, "12", f.projects["p"].RequestID)
	require.Zero(t, f.projects["p"].Degree)
	require.NotContains(t, f.index, "p")
	require.Equal(t, 1.0, f.projects["q"].Degree)
	require.Contains(t, f.index, "q")
	require.Equal(t, entity.ProjectTrackingPhaseFinalized, f.checkpoint.Phase)
}

func TestRecoveryFencesPausedAbsentProjectClosure(t *testing.T) {
	f := newFixture(t)
	f.request("10", entity.RequestStateFailed)
	f.fact("10", "p", 1)
	f.complete("10")
	f.request("11", entity.RequestStateFailed)
	held, err := f.deliver(f.controller, "11")
	require.NoError(t, err)
	require.Zero(t, held)
	require.Equal(t, entity.ProjectTrackingPhaseFinalizing, f.checkpoint.Phase)

	f.updateSummary.After(f.summaries.EXPECT().Update(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, summary entity.ProjectSummary, oldVersion, _ int32) error {
		require.Zero(t, summary.Degree)
		_, err := f.deliver(f.recovery, "11")
		require.NoError(t, err)
		f.request("12", entity.RequestStateFailed)
		f.fact("12", "p", 1)
		f.complete("12")
		require.NotEqual(t, oldVersion, f.projects["p"].Version)
		return storage.ErrVersionMismatch
	}))
	_, err = f.deliver(f.controller, "11")
	require.ErrorIs(t, err, storage.ErrVersionMismatch)
	require.Equal(t, "12", f.projects["p"].RequestID)
	require.Equal(t, 1.0, f.projects["p"].Degree)
	require.Equal(t, "12", f.projects["p"].FirstBrokenRequestID)
	require.Equal(t, "12", f.index["p"].FirstBrokenRequestID)
	require.Equal(t, entity.ProjectTrackingPhaseFinalized, f.checkpoint.Phase)
	require.Zero(t, f.observations["p"]["11"].Degree)
	require.Equal(t, "10", f.observations["p"]["11"].FirstBrokenRequestID)
	require.Equal(t, "12", f.observations["p"]["12"].FirstBrokenRequestID)

	_, err = f.deliver(f.recovery, "11")
	require.NoError(t, err)
	require.Equal(t, "12", f.checkpoint.RequestID)
}

func TestRecoveryLifecycleMetrics(t *testing.T) {
	for _, test := range []struct {
		name   string
		degree float64
		fail   string
	}{
		{"initial green", 0, ""},
		{"initial broken", 1, ""},
		{"failed summary create", 1, "summary"},
		{"failed index create", 1, "index"},
	} {
		t.Run(test.name, func(t *testing.T) {
			f := newFixture(t)
			f.request("10", entity.RequestStateFailed)
			f.fact("10", "p", test.degree)
			f.checkpoint = entity.ProjectTrackingState{RequestID: "10", CursorProject: "p", Phase: entity.ProjectTrackingPhaseRefreshing, Version: 1}
			switch test.fail {
			case "summary":
				f.createSummary.After(f.summaries.EXPECT().Create(gomock.Any(), gomock.Any()).Return(assert.AnError))
			case "index":
				f.createIndex.After(f.broken.EXPECT().Create(gomock.Any(), gomock.Any()).Return(assert.AnError))
			}
			if test.fail != "" {
				_, err := f.deliver(f.recovery, "10")
				require.ErrorIs(t, err, assert.AnError)
				if test.fail == "summary" {
					assertProjectLifecycleMetrics(t, f, 0, 0, nil)
				} else {
					assertProjectLifecycleMetrics(t, f, 1, 0, nil)
				}
			}
			for range 2 {
				_, err := f.deliver(f.recovery, "10")
				require.NoError(t, err)
			}
			assertProjectLifecycleMetrics(t, f, int64(test.degree), 0, nil)
			f.now += time.Minute.Milliseconds()
			f.request("11", entity.RequestStateFailed)
			f.fact("11", "p", 0)
			f.complete("11")
			if test.degree == 0 {
				assertProjectLifecycleMetrics(t, f, 0, 0, nil)
			} else {
				assertProjectLifecycleMetrics(t, f, 1, 1, map[time.Duration]int64{time.Minute: 1})
			}
		})
	}
}
