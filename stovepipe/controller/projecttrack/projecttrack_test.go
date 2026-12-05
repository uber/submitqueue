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
	"fmt"
	"math"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	entityqueue "github.com/uber/submitqueue/platform/base/messagequeue"
	consumermock "github.com/uber/submitqueue/platform/consumer/mock"
	"github.com/uber/submitqueue/stovepipe/core/requestlog"
	"github.com/uber/submitqueue/stovepipe/entity"
	"go.uber.org/mock/gomock"
)

func TestProjectLifecycle(t *testing.T) {
	f := newFixture(t)
	f.request("10", entity.RequestStateFailed)
	f.fact("10", "broken", 0.5)
	f.fact("10", "healthy", 0)
	f.complete("10")
	first := f.projects["broken"]
	require.Equal(t, entity.ProjectSummary{Project: "broken", Degree: 0.5, RequestID: "10", ChangedAtMs: 1000, FirstBrokenRequestID: "10", BrokenSinceMs: 1000, Version: 1}, first)
	require.Zero(t, f.projects["healthy"].Degree)
	require.Equal(t, entity.BrokenProject{Project: "broken", FirstBrokenRequestID: "10"}, f.index["broken"])
	require.NotContains(t, f.index, "healthy")

	f.now = 2000
	f.request("11", entity.RequestStateFailed)
	f.fact("11", "broken", 0.75)
	f.complete("11")
	require.Equal(t, 0.75, f.projects["broken"].Degree)
	require.Equal(t, int64(1000), f.projects["broken"].BrokenSinceMs)
	require.Equal(t, "10", f.projects["broken"].FirstBrokenRequestID)
	require.Equal(t, int64(2000), f.projects["broken"].ChangedAtMs)
	require.Equal(t, "10", f.projects["healthy"].RequestID)

	f.now = 3000
	f.request("12", entity.RequestStateFailed)
	f.fact("12", "broken", 0)
	f.complete("12")
	require.Zero(t, f.projects["broken"].BrokenSinceMs)
	require.Empty(t, f.projects["broken"].FirstBrokenRequestID)
	require.Empty(t, f.index)

	f.now = 4000
	f.request("13", entity.RequestStateFailed)
	f.fact("13", "broken", 1)
	f.complete("13")
	require.Equal(t, "13", f.projects["broken"].FirstBrokenRequestID)
	require.Equal(t, int64(4000), f.projects["broken"].BrokenSinceMs)
	require.Equal(t, "13", f.index["broken"].FirstBrokenRequestID)
	before := f.projects["broken"]
	f.complete("13")
	held, err := f.deliver(f.controller, "10")
	require.NoError(t, err)
	require.Equal(t, int64(-1), held)
	require.Equal(t, before, f.projects["broken"])
}

func TestRepositoryGreenRecoversWithoutReadingBookmark(t *testing.T) {
	f := newFixture(t)
	f.request("10", entity.RequestStateFailed)
	for _, p := range []string{"a", "b", "c"} {
		f.fact("10", p, 1)
	}
	f.complete("10")
	f.request("11", entity.RequestStateSucceeded)
	f.fact("11", "a", 0)
	f.now = 2000
	f.complete("11")
	require.Empty(t, f.index)
	require.Len(t, f.projects, 3)
	for _, s := range f.projects {
		require.Equal(t, "11", s.RequestID)
		require.Zero(t, s.Degree)
		require.Zero(t, s.BrokenSinceMs)
		require.Equal(t, int64(2000), s.ChangedAtMs)
	}
}

func TestReadinessAndOrder(t *testing.T) {
	for _, scenario := range []string{"nonterminal", "analysis pending", "earlier request active", "recovery active", "analysis abandoned"} {
		t.Run(scenario, func(t *testing.T) {
			f := newFixture(t)
			r := f.request("11", entity.RequestStateFailed)
			f.fact("11", "p", 1)
			completion := requestlog.NewRequestEventLog(r, entity.RequestEventProjectAnalysisCompleted, r.TerminalBuildID, nil)
			switch scenario {
			case "nonterminal":
				r.State = entity.RequestStateProcessing
				f.requests[r.ID] = r
			case "analysis pending":
				delete(f.logs, r.ID+":"+completion.ID)
			case "analysis abandoned":
				delete(f.logs, r.ID+":"+completion.ID)
				log := requestlog.NewRequestEventLog(r, entity.RequestEventProjectAnalysisAbandoned, "projects", nil)
				f.logs[r.ID+":"+log.ID] = log
			case "earlier request active":
				f.progress = entity.ProjectTrackingState{RequestID: "10", Phase: entity.ProjectTrackingPhaseApplying, Version: 1}
			case "recovery active":
				f.progress = entity.ProjectTrackingState{RequestID: "11", Phase: entity.ProjectTrackingPhaseAbandoning, Version: 1}
			}
			held, err := f.deliver(f.controller, r.ID)
			if scenario == "analysis abandoned" {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
				require.Equal(t, _analysisWaitMs, held)
			}
			require.Empty(t, f.projects)
		})
	}
}

func TestTerminalRequestsWithoutResults(t *testing.T) {
	for _, state := range []entity.RequestState{entity.RequestStateSuperseded, entity.RequestStateCancelled, entity.RequestStateFailed} {
		t.Run(string(state), func(t *testing.T) {
			f := newFixture(t)
			r := f.request("10", state)
			r.TerminalBuildID = ""
			f.requests[r.ID] = r
			f.complete(r.ID)
			require.Empty(t, f.projects)
		})
	}
}

func TestBatchesResumeAndDoNotSkipDeletedCursor(t *testing.T) {
	f := newFixture(t)
	f.request("10", entity.RequestStateFailed)
	for i := range _projectBatchSize + 1 {
		f.fact("10", fmt.Sprintf("p%04d", i), 1)
	}
	held, err := f.deliver(f.controller, "10")
	require.NoError(t, err)
	require.Zero(t, held)
	require.Len(t, f.projects, _projectBatchSize)
	require.Equal(t, entity.ProjectTrackingPhaseApplying, f.progress.Phase)
	first := f.projects[f.progress.CursorProject]
	f.now = 2000
	f.complete("10")
	require.Len(t, f.projects, _projectBatchSize+1)
	require.Equal(t, first, f.projects[first.Project])

	f.request("11", entity.RequestStateSucceeded)
	held, err = f.deliver(f.controller, "11")
	require.NoError(t, err)
	require.Zero(t, held)
	require.Equal(t, entity.ProjectTrackingPhaseRecovering, f.progress.Phase)
	held, err = f.deliver(f.controller, "11")
	require.NoError(t, err)
	require.Zero(t, held)
	require.Len(t, f.index, 1)
	require.NotContains(t, f.index, f.progress.CursorProject)
	f.complete("11")
	require.Empty(t, f.index)
	require.Len(t, f.projects, _projectBatchSize+1)
}

func TestProjectionFailuresRepairBeforeAdvancing(t *testing.T) {
	for _, operation := range []string{"summary create", "index create", "index delete", "index replace"} {
		t.Run(operation, func(t *testing.T) {
			f := newFixture(t)
			if operation == "index delete" {
				f.request("9", entity.RequestStateFailed)
				f.fact("9", "p", 1)
				f.complete("9")
			}
			f.request("10", entity.RequestStateFailed)
			degree := 1.0
			if operation == "index delete" {
				degree = 0
			}
			f.fact("10", "p", degree)
			switch operation {
			case "summary create":
				f.createSummary.After(f.summaries.EXPECT().Create(gomock.Any(), gomock.Any()).Return(assert.AnError))
			case "index create":
				f.createIndex.After(f.broken.EXPECT().Create(gomock.Any(), gomock.Any()).Return(assert.AnError))
			case "index delete":
				f.deleteIndex.After(f.broken.EXPECT().Delete(gomock.Any(), gomock.Any()).Return(false, assert.AnError))
			case "index replace":
				f.index["p"] = entity.BrokenProject{Project: "p", FirstBrokenRequestID: "1"}
				f.replaceIndex.After(f.broken.EXPECT().Replace(gomock.Any(), gomock.Any(), "1").Return(false, assert.AnError))
			}
			_, err := f.deliver(f.controller, "10")
			require.ErrorIs(t, err, assert.AnError)
			require.Equal(t, "p", f.progress.CursorProject)
			require.Equal(t, entity.ProjectTrackingPhaseApplying, f.progress.Phase)
			before := f.projects["p"]
			f.now = 2000
			f.complete("10")
			if before.Version != 0 {
				require.Equal(t, before, f.projects["p"])
			}
			if degree == 0 {
				require.Empty(t, f.index)
			} else {
				require.Equal(t, "10", f.index["p"].FirstBrokenRequestID)
			}
		})
	}
}

func TestStaleAndMissingIndexEntries(t *testing.T) {
	f := newFixture(t)
	f.request("10", entity.RequestStateFailed)
	f.fact("10", "p", 1)
	f.complete("10")
	f.index["p"] = entity.BrokenProject{Project: "p", FirstBrokenRequestID: "1"}
	f.index["orphan"] = entity.BrokenProject{Project: "orphan", FirstBrokenRequestID: "1"}
	f.request("11", entity.RequestStateSucceeded)
	f.complete("11")
	require.Empty(t, f.index)
	require.NotContains(t, f.projects, "orphan")
	require.Zero(t, f.projects["p"].Degree)
}

func TestInvalidSourcesCannotStartProjectWrite(t *testing.T) {
	for _, scenario := range []string{"wrong request", "wrong uri", "invalid degree", "invalid timestamp", "newer summary", "exhausted checkpoint", "exhausted summary"} {
		t.Run(scenario, func(t *testing.T) {
			f := newFixture(t)
			r := f.request("10", entity.RequestStateFailed)
			f.fact("10", "p", 1)
			fact := f.facts[r.URI]["p"]
			switch scenario {
			case "wrong request":
				fact.RequestID = "9"
			case "wrong uri":
				fact.URI = "other"
			case "invalid degree":
				fact.Degree = math.NaN()
			case "invalid timestamp":
				fact.CreatedAt = 0
			case "newer summary":
				f.projects["p"] = entity.ProjectSummary{Project: "p", RequestID: "11", Degree: 0, ChangedAtMs: 100, Version: 1}
			case "exhausted checkpoint":
				f.progress = entity.ProjectTrackingState{RequestID: "9", Phase: entity.ProjectTrackingPhaseCompleted, Version: math.MaxInt32}
			case "exhausted summary":
				f.projects["p"] = entity.ProjectSummary{Project: "p", RequestID: "9", Degree: 0, ChangedAtMs: 100, Version: math.MaxInt32}
			}
			f.facts[r.URI]["p"] = fact
			before := f.projects["p"]
			_, err := f.deliver(f.controller, "10")
			require.Error(t, err)
			require.Equal(t, before, f.projects["p"])
			require.Empty(t, f.index)
		})
	}
}

func TestRejectMalformedMessages(t *testing.T) {
	for _, msg := range []entityqueue.Message{
		{Payload: []byte("not json")},
		{Tenant: "other", PartitionKey: testQueue, Payload: []byte(`{"queue_name":"validation/main","request_id":"10"}`)},
		{Tenant: testQueue, PartitionKey: "wrong", Payload: []byte(`{"queue_name":"validation/main","request_id":"10"}`)},
		{Tenant: testQueue, PartitionKey: testQueue, Payload: []byte(`{"queue_name":"validation/main","request_id":"01"}`)},
	} {
		t.Run(string(msg.Payload)+msg.Tenant+msg.PartitionKey, func(t *testing.T) {
			f := newFixture(t)
			delivery := consumermock.NewMockDelivery(f.mocks)
			delivery.EXPECT().Message().Return(msg)
			require.Error(t, f.controller.Process(context.Background(), delivery))
		})
	}
}

func TestUnchangedResultAdvancesSourceWithoutRestartingBreakage(t *testing.T) {
	f := newFixture(t)
	for _, requestID := range []string{"10", "11"} {
		f.request(requestID, entity.RequestStateFailed)
		f.fact(requestID, "p", 0.5)
		f.complete(requestID)
		f.now += 1000
	}
	summary := f.projects["p"]
	require.Equal(t, "11", summary.RequestID)
	require.Equal(t, int64(1000), summary.ChangedAtMs)
	require.Equal(t, int64(1000), summary.BrokenSinceMs)
	require.Equal(t, "10", summary.FirstBrokenRequestID)
	require.Equal(t, "10", f.index["p"].FirstBrokenRequestID)
}

func TestCompletedAnalysisWinsOverAbandonment(t *testing.T) {
	f := newFixture(t)
	request := f.request("10", entity.RequestStateFailed)
	f.fact("10", "p", 1)
	log := requestlog.NewRequestEventLog(request, entity.RequestEventProjectAnalysisAbandoned, "projects", nil)
	f.logs[request.ID+":"+log.ID] = log
	f.complete("10")
	require.Equal(t, 1.0, f.projects["p"].Degree)
}
