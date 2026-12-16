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
	"sort"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/uber-go/tally"
	entityqueue "github.com/uber/submitqueue/platform/base/messagequeue"
	"github.com/uber/submitqueue/platform/consumer"
	consumermock "github.com/uber/submitqueue/platform/consumer/mock"
	"github.com/uber/submitqueue/platform/metrics"
	stovepipemq "github.com/uber/submitqueue/stovepipe/core/messagequeue"
	"github.com/uber/submitqueue/stovepipe/core/queueconfig"
	"github.com/uber/submitqueue/stovepipe/core/requestlog"
	"github.com/uber/submitqueue/stovepipe/entity"
	configmock "github.com/uber/submitqueue/stovepipe/extension/queueconfig/mock"
	"github.com/uber/submitqueue/stovepipe/extension/storage"
	storagemock "github.com/uber/submitqueue/stovepipe/extension/storage/mock"
	"go.uber.org/mock/gomock"
	"go.uber.org/zap"
)

const testQueue = "validation/main"

type fixture struct {
	*projectStateFixture
	controller *Controller
	config     queueconfig.QueueConfig
	readConfig *gomock.Call
	getFact    *gomock.Call
	scope      tally.TestScope
	recovery   *DLQController
	facts      map[string]map[string]entity.ValidationFact
	requests   map[int64]entity.Request
	logs       map[string]entity.RequestLog
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	f := &fixture{
		projectStateFixture: newProjectStateFixture(t),
		scope:               tally.NewTestScope("", nil),
		facts:               map[string]map[string]entity.ValidationFact{},
		requests:            map[int64]entity.Request{},
		logs:                map[string]entity.RequestLog{},
	}
	factory := storagemock.NewMockFactory(f.mocks)
	factory.EXPECT().For(storage.Config{QueueName: testQueue}).Return(f.store, nil).AnyTimes()
	configs := configmock.NewMockStore(f.mocks)
	f.config = queueconfig.QueueConfig{Name: testQueue, Stages: queueconfig.DefaultStages()}
	f.readConfig = configs.EXPECT().Get(gomock.Any(), testQueue).Return(f.config, nil).AnyTimes()
	f.controller = NewController(zap.NewNop().Sugar(), f.scope, factory, configs, stovepipemq.TopicKeyProjectTrack, "projecttrack")
	f.controller.nowMs = func() int64 { return f.now }
	f.recovery = NewDLQController(zap.NewNop().Sugar(), f.scope, factory, "projecttrack_dlq", "projecttrack_dlq")
	f.recovery.nowMs = f.controller.nowMs
	facts := storagemock.NewMockValidationFactStore(f.mocks)
	requests := storagemock.NewMockRequestStore(f.mocks)
	logs := storagemock.NewMockRequestLogStore(f.mocks)
	f.store.EXPECT().GetValidationFactStore().Return(facts).AnyTimes()
	f.store.EXPECT().GetRequestStore().Return(requests).AnyTimes()
	f.store.EXPECT().GetRequestLogStore().Return(logs).AnyTimes()
	f.broken.EXPECT().List(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, b storage.BrokenProjectRange) ([]entity.BrokenProject, error) {
		var rows []entity.BrokenProject
		for _, e := range f.index {
			if e.Project > b.AfterProject {
				rows = append(rows, e)
			}
		}
		sort.Slice(rows, func(i, j int) bool { return rows[i].Project < rows[j].Project })
		return rows[:min(len(rows), b.Limit)], nil
	}).AnyTimes()
	f.getFact = facts.EXPECT().Get(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, uri, p string) (entity.ValidationFact, error) {
		fact, ok := f.facts[uri][p]
		if !ok {
			return entity.ValidationFact{}, storage.ErrNotFound
		}
		return fact, nil
	}).AnyTimes()
	facts.EXPECT().ListProjects(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, uri, after string, limit int) ([]entity.ValidationFact, error) {
		var rows []entity.ValidationFact
		for _, fact := range f.facts[uri] {
			if fact.Project > after {
				rows = append(rows, fact)
			}
		}
		sort.Slice(rows, func(i, j int) bool { return rows[i].Project < rows[j].Project })
		return rows[:min(len(rows), limit)], nil
	}).AnyTimes()
	requests.EXPECT().Get(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, r int64) (entity.Request, error) {
		request, ok := f.requests[r]
		if !ok {
			return entity.Request{}, storage.ErrNotFound
		}
		return request, nil
	}).AnyTimes()
	logs.EXPECT().Get(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, r int64, key string) (entity.RequestLog, error) {
		log, ok := f.logs[entity.FormatRequestID(r)+":"+key]
		if !ok {
			return entity.RequestLog{}, storage.ErrNotFound
		}
		return log, nil
	}).AnyTimes()
	return f
}

func (f *fixture) request(id int64, state entity.RequestState) entity.Request {
	f.t.Helper()
	r := entity.Request{
		ID:              id,
		Queue:           testQueue,
		URI:             "commit/" + entity.FormatRequestID(id),
		State:           state,
		TerminalBuildID: "build/" + entity.FormatRequestID(id),
		BuildStrategy:   entity.BuildStrategyIncrementalSinceGreen,
		BaseURI:         "baseline",
	}
	f.requests[id] = r
	f.facts[r.URI] = map[string]entity.ValidationFact{}
	log := requestlog.NewRequestEventLog(r, entity.RequestEventProjectAnalysisCompleted, r.TerminalBuildID, nil)
	log.TimestampMs = f.now
	f.logs[entity.FormatRequestID(id)+":"+log.ID] = log
	recorded := requestlog.NewRequestEventLog(r, entity.RequestEventProjectFactsRecorded, "all", nil)
	f.logs[entity.FormatRequestID(id)+":"+recorded.ID] = recorded
	return r
}

func (f *fixture) fact(requestID int64, project string, degree float64) {
	f.t.Helper()
	r := f.requests[requestID]
	f.facts[r.URI][project] = entity.ValidationFact{URI: r.URI, RequestID: requestID, Project: project, Degree: degree, CreatedAt: 100}
}

func (f *fixture) deliver(controller consumer.Controller, requestID int64) (int64, error) {
	f.t.Helper()
	payload, err := stovepipemq.Marshal(&stovepipemq.ProjectTrack{QueueName: testQueue, RequestId: requestID})
	require.NoError(f.t, err)
	d := consumermock.NewMockDelivery(f.mocks)
	d.EXPECT().Message().Return(entityqueue.Message{ID: "job/" + entity.FormatRequestID(requestID), Tenant: testQueue, PartitionKey: testQueue, Payload: payload})
	held := int64(-1)
	d.EXPECT().Hold(gomock.Any()).Do(func(delay int64) { held = delay }).MaxTimes(1)
	ctx := metrics.WithContextTags(context.Background(), metrics.NewTag("queue", testQueue))
	err = controller.Process(ctx, d)
	return held, err
}

func (f *fixture) complete(requestID int64) {
	f.t.Helper()
	for range 10 {
		held, err := f.deliver(f.controller, requestID)
		require.NoError(f.t, err)
		if held == -1 {
			require.Equal(f.t, entity.ProjectTrackingPhaseFinalized, f.checkpoint.Phase)
			return
		}
		require.Zero(f.t, held)
	}
	require.FailNow(f.t, "project tracking did not finish")
}

func TestRepositoryGreenRecoversWithoutReadingBookmark(t *testing.T) {
	f := newFixture(t)
	f.request(10, entity.RequestStateFailed)
	for _, p := range []string{"a", "b", "c"} {
		f.fact(10, p, 1)
	}
	f.complete(10)
	f.request(11, entity.RequestStateSucceeded)
	f.fact(11, "a", 0)
	f.now = 2000
	f.complete(11)
	require.Empty(t, f.index)
	require.Len(t, f.projects, 3)
	for _, s := range f.projects {
		require.Equal(t, int64(11), s.RequestID)
		require.Zero(t, s.Degree)
		require.Zero(t, s.BrokenSinceMs)
		require.Equal(t, int64(2000), s.ChangedAtMs)
	}
}

func TestBaselineComparisonRecoversOmittedProject(t *testing.T) {
	f := newFixture(t)
	f.request(10, entity.RequestStateFailed)
	f.fact(10, "reverted", 1)
	f.fact(10, "still-broken", 1)
	f.complete(10)

	f.now = 2000
	f.request(11, entity.RequestStateFailed)
	f.fact(11, "still-broken", 1)
	f.complete(11)

	recovered := f.projects["reverted"]
	require.Equal(t, int64(11), recovered.RequestID)
	require.Zero(t, recovered.Degree)
	require.Zero(t, recovered.BrokenSinceMs)
	require.Empty(t, recovered.FirstBrokenRequestID)
	require.Equal(t, int64(2000), recovered.ChangedAtMs)
	require.NotContains(t, f.index, "reverted")

	broken := f.projects["still-broken"]
	require.Equal(t, int64(11), broken.RequestID)
	require.Equal(t, 1.0, broken.Degree)
	require.Equal(t, int64(10), broken.FirstBrokenRequestID)
	require.Equal(t, int64(1000), broken.BrokenSinceMs)
	require.Equal(t, int64(10), f.index["still-broken"].FirstBrokenRequestID)
}

func TestBaselineComparisonRequiresExactProjectIdentity(t *testing.T) {
	f := newFixture(t)
	f.request(10, entity.RequestStateFailed)
	f.fact(10, "Foo", 1)
	f.complete(10)

	request := f.request(11, entity.RequestStateFailed)
	f.fact(11, "foo", 1)
	facts := f.store.GetValidationFactStore().(*storagemock.MockValidationFactStore)
	f.getFact.After(facts.EXPECT().Get(gomock.Any(), request.URI, "Foo").Return(f.facts[request.URI]["foo"], nil))
	f.complete(11)

	require.Zero(t, f.projects["Foo"].Degree)
	require.Equal(t, int64(11), f.projects["Foo"].RequestID)
	require.NotContains(t, f.index, "Foo")
	require.Equal(t, 1.0, f.projects["foo"].Degree)
	require.Contains(t, f.index, "foo")
}

func TestEmptyBaselineComparisonRecoversAllBrokenProjects(t *testing.T) {
	f := newFixture(t)
	f.request(10, entity.RequestStateFailed)
	for _, project := range []string{"a", "b"} {
		f.fact(10, project, 1)
	}
	f.complete(10)

	f.request(11, entity.RequestStateFailed)
	f.complete(11)
	require.Empty(t, f.index)
	require.Len(t, f.projects, 2)
	for _, summary := range f.projects {
		require.Equal(t, int64(11), summary.RequestID)
		require.Zero(t, summary.Degree)
	}
}

func TestSkippedProjectResultsDoNotEstablishRecovery(t *testing.T) {
	f := newFixture(t)
	f.request(10, entity.RequestStateFailed)
	f.fact(10, "p", 1)
	f.complete(10)
	previous := f.projects["p"]

	request := f.request(11, entity.RequestStateFailed)
	f.fact(11, "partial", 1)
	recorded := requestlog.NewRequestEventLog(request, entity.RequestEventProjectFactsRecorded, "all", nil)
	delete(f.logs, entity.FormatRequestID(request.ID)+":"+recorded.ID)
	f.complete(11)

	require.Equal(t, previous, f.projects["p"])
	require.NotContains(t, f.projects, "partial")
	require.Equal(t, int64(10), f.index["p"].FirstBrokenRequestID)
}

func TestFailedFullBuildDoesNotInferRecovery(t *testing.T) {
	f := newFixture(t)
	f.request(10, entity.RequestStateFailed)
	f.fact(10, "p", 1)
	f.complete(10)
	previous := f.projects["p"]

	request := f.request(11, entity.RequestStateFailed)
	request.BuildStrategy, request.BaseURI = entity.BuildStrategyFull, ""
	f.requests[request.ID] = request
	f.complete(11)

	require.Equal(t, previous, f.projects["p"])
	require.Equal(t, int64(10), f.index["p"].FirstBrokenRequestID)
}

func TestRepositoryGreenRecoversWithoutProjectResults(t *testing.T) {
	f := newFixture(t)
	f.request(10, entity.RequestStateFailed)
	f.fact(10, "p", 1)
	f.complete(10)

	request := f.request(11, entity.RequestStateSucceeded)
	request.BuildStrategy, request.BaseURI = entity.BuildStrategyFull, ""
	f.requests[request.ID] = request
	recorded := requestlog.NewRequestEventLog(request, entity.RequestEventProjectFactsRecorded, "all", nil)
	delete(f.logs, entity.FormatRequestID(request.ID)+":"+recorded.ID)
	f.complete(11)

	require.Empty(t, f.index)
	require.Zero(t, f.projects["p"].Degree)
	require.Equal(t, int64(11), f.projects["p"].RequestID)
}

func TestAbsentProjectRecoveryResumesAcrossBatches(t *testing.T) {
	f := newFixture(t)
	f.request(10, entity.RequestStateFailed)
	for i := range 2*_projectBatchSize + 5 {
		f.fact(10, fmt.Sprintf("p%04d", i), 1)
	}
	f.complete(10)

	f.now = 2000
	f.request(11, entity.RequestStateFailed)
	for i := range 2*_projectBatchSize + 5 {
		if i%2 == 0 {
			f.fact(11, fmt.Sprintf("p%04d", i), 1)
		}
	}
	f.complete(11)

	require.Len(t, f.index, _projectBatchSize+3)
	for i := range 2*_projectBatchSize + 5 {
		project := fmt.Sprintf("p%04d", i)
		summary := f.projects[project]
		require.Equal(t, int64(11), summary.RequestID)
		if i%2 == 0 {
			require.Equal(t, 1.0, summary.Degree)
			require.Equal(t, int64(1000), summary.BrokenSinceMs)
			require.Contains(t, f.index, project)
		} else {
			require.Zero(t, summary.Degree)
			require.Zero(t, summary.BrokenSinceMs)
			require.NotContains(t, f.index, project)
		}
	}
}

func TestAbsentProjectRecoveryRepairsInterruptedIndexDelete(t *testing.T) {
	f := newFixture(t)
	f.request(10, entity.RequestStateFailed)
	f.fact(10, "p", 1)
	f.complete(10)
	f.request(11, entity.RequestStateFailed)
	held, err := f.deliver(f.controller, 11)
	require.NoError(t, err)
	require.Zero(t, held)
	require.Equal(t, entity.ProjectTrackingPhaseFinalizing, f.checkpoint.Phase)

	f.now = 2000
	f.deleteIndex.After(f.broken.EXPECT().Delete(gomock.Any(), gomock.Any()).Return(false, assert.AnError))
	_, err = f.deliver(f.controller, 11)
	require.ErrorIs(t, err, assert.AnError)
	recovered := f.projects["p"]
	require.Zero(t, recovered.Degree)
	require.Contains(t, f.index, "p")
	require.Equal(t, "p", f.checkpoint.CursorProject)
	require.Equal(t, entity.ProjectTrackingPhaseFinalizing, f.checkpoint.Phase)

	f.now = 3000
	f.complete(11)
	require.Equal(t, recovered, f.projects["p"])
	require.Empty(t, f.index)
}

func TestReadinessAndOrder(t *testing.T) {
	for _, scenario := range []string{"nonterminal", "analysis pending", "earlier request active", "recovery active", "analysis abandoned", "configuration unavailable"} {
		t.Run(scenario, func(t *testing.T) {
			f := newFixture(t)
			f.config.Stages.ProjectTrack.RecheckDelayMs = 123
			f.readConfig.Return(f.config, nil)
			r := f.request(11, entity.RequestStateFailed)
			f.fact(11, "p", 1)
			completion := requestlog.NewRequestEventLog(r, entity.RequestEventProjectAnalysisCompleted, r.TerminalBuildID, nil)
			switch scenario {
			case "configuration unavailable":
				f.readConfig.Return(queueconfig.QueueConfig{}, assert.AnError)
			case "nonterminal":
				r.State = entity.RequestStateProcessing
				f.requests[r.ID] = r
			case "analysis pending":
				delete(f.logs, entity.FormatRequestID(r.ID)+":"+completion.ID)
			case "analysis abandoned":
				delete(f.logs, entity.FormatRequestID(r.ID)+":"+completion.ID)
				log := requestlog.NewRequestEventLog(r, entity.RequestEventProjectAnalysisAbandoned, "projects", nil)
				f.logs[entity.FormatRequestID(r.ID)+":"+log.ID] = log
			case "earlier request active":
				f.checkpoint = entity.ProjectTrackingState{RequestID: int64(10), Phase: entity.ProjectTrackingPhaseRefreshing, Version: 1}
			case "recovery active":
				f.checkpoint = entity.ProjectTrackingState{RequestID: int64(11), Phase: entity.ProjectTrackingPhaseAbandoning, Version: 1}
			}
			held, err := f.deliver(f.controller, r.ID)
			if scenario == "configuration unavailable" {
				require.ErrorIs(t, err, assert.AnError)
			} else if scenario == "analysis abandoned" {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
				require.Equal(t, f.config.Stages.ProjectTrack.RecheckDelayMs, held)

				f.config.Stages.ProjectTrack.RecheckDelayMs = 456
				f.readConfig.Return(f.config, nil)
				held, err = f.deliver(f.controller, r.ID)
				require.NoError(t, err)
				require.Equal(t, f.config.Stages.ProjectTrack.RecheckDelayMs, held)
			}
			require.Empty(t, f.projects)
		})
	}
}

func TestTerminalRequestsWithoutResults(t *testing.T) {
	for _, state := range []entity.RequestState{entity.RequestStateSuperseded, entity.RequestStateCancelled, entity.RequestStateFailed} {
		t.Run(string(state), func(t *testing.T) {
			f := newFixture(t)
			r := f.request(10, state)
			if state != entity.RequestStateCancelled {
				r.TerminalBuildID = ""
			}
			f.requests[r.ID] = r
			clear(f.logs)
			f.complete(r.ID)
			require.Empty(t, f.projects)
		})
	}
}

func TestProjectResultsResumeAcrossBatches(t *testing.T) {
	f := newFixture(t)
	f.request(10, entity.RequestStateFailed)
	for i := range _projectBatchSize + 1 {
		f.fact(10, fmt.Sprintf("p%04d", i), 1)
	}
	held, err := f.deliver(f.controller, 10)
	require.NoError(t, err)
	require.Zero(t, held)
	require.Len(t, f.projects, _projectBatchSize)
	require.Equal(t, entity.ProjectTrackingPhaseRefreshing, f.checkpoint.Phase)
	first := f.projects[f.checkpoint.CursorProject]
	f.now = 2000
	f.complete(10)
	require.Len(t, f.projects, _projectBatchSize+1)
	require.Equal(t, first, f.projects[first.Project])
}

func TestRepositoryGreenResumesPastDeletedCursor(t *testing.T) {
	f := newFixture(t)
	f.request(10, entity.RequestStateFailed)
	for i := range _projectBatchSize + 1 {
		f.fact(10, fmt.Sprintf("p%04d", i), 1)
	}
	f.complete(10)

	f.request(11, entity.RequestStateSucceeded)
	held, err := f.deliver(f.controller, 11)
	require.NoError(t, err)
	require.Zero(t, held)
	require.Equal(t, entity.ProjectTrackingPhaseFinalizing, f.checkpoint.Phase)
	held, err = f.deliver(f.controller, 11)
	require.NoError(t, err)
	require.Zero(t, held)
	require.Len(t, f.index, 1)
	require.NotContains(t, f.index, f.checkpoint.CursorProject)
	f.complete(11)
	require.Empty(t, f.index)
	require.Len(t, f.projects, _projectBatchSize+1)
}

func TestStaleAndMissingIndexEntries(t *testing.T) {
	f := newFixture(t)
	f.request(10, entity.RequestStateFailed)
	f.fact(10, "p", 1)
	f.complete(10)
	f.index["p"] = entity.BrokenProject{Project: "p", FirstBrokenRequestID: int64(1)}
	f.index["orphan"] = entity.BrokenProject{Project: "orphan", FirstBrokenRequestID: int64(1)}
	f.request(11, entity.RequestStateSucceeded)
	f.complete(11)
	require.Empty(t, f.index)
	require.NotContains(t, f.projects, "orphan")
	require.Zero(t, f.projects["p"].Degree)
}

func TestInvalidSourcesCannotStartProjectWrite(t *testing.T) {
	for _, scenario := range []string{"wrong request", "wrong uri", "invalid degree", "invalid timestamp", "exhausted checkpoint"} {
		t.Run(scenario, func(t *testing.T) {
			f := newFixture(t)
			r := f.request(10, entity.RequestStateFailed)
			f.fact(10, "p", 1)
			fact := f.facts[r.URI]["p"]
			switch scenario {
			case "wrong request":
				fact.RequestID = int64(9)
			case "wrong uri":
				fact.URI = "other"
			case "invalid degree":
				fact.Degree = math.NaN()
			case "invalid timestamp":
				fact.CreatedAt = 0
			case "exhausted checkpoint":
				f.checkpoint = entity.ProjectTrackingState{RequestID: int64(9), Phase: entity.ProjectTrackingPhaseFinalized, Version: math.MaxInt32}
			}
			f.facts[r.URI]["p"] = fact
			before := f.projects["p"]
			_, err := f.deliver(f.controller, 10)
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

func TestCompletedAnalysisWinsOverAbandonment(t *testing.T) {
	f := newFixture(t)
	request := f.request(10, entity.RequestStateFailed)
	f.fact(10, "p", 1)
	log := requestlog.NewRequestEventLog(request, entity.RequestEventProjectAnalysisAbandoned, "projects", nil)
	f.logs[entity.FormatRequestID(request.ID)+":"+log.ID] = log
	f.complete(10)
	require.Equal(t, 1.0, f.projects["p"].Degree)
}

func TestCompletedAndOlderDeliveriesLeaveProjectStateUnchanged(t *testing.T) {
	f := newFixture(t)
	f.request(10, entity.RequestStateFailed)
	f.fact(10, "p", 1)
	f.complete(10)
	f.request(11, entity.RequestStateFailed)
	f.fact(11, "p", 0.5)
	f.complete(11)
	before := f.projects["p"]
	for _, requestID := range []int64{11, 10} {
		held, err := f.deliver(f.controller, requestID)
		require.NoError(t, err)
		require.Equal(t, int64(-1), held)
		require.Equal(t, before, f.projects["p"])
	}
}

func assertProjectLifecycleMetrics(t *testing.T, f *fixture, broken, recovered int64, recoveryBuckets map[time.Duration]int64) {
	t.Helper()
	const prefix = "projecttrack_controller.project_lifecycle."
	snapshot := f.scope.Snapshot()
	for name, want := range map[string]int64{"broke": broken, "recovered": recovered} {
		var total int64
		for _, counter := range snapshot.Counters() {
			if counter.Name() != prefix+name {
				continue
			}
			assert.Equal(t, testQueue, counter.Tags()["queue"])
			if name == "recovered" {
				assert.Contains(t, []string{"project_fact", "baseline_unchanged", "repository_green"}, counter.Tags()["reason"])
				assert.Len(t, counter.Tags(), 2)
			} else {
				assert.Len(t, counter.Tags(), 1)
			}
			total += counter.Value()
		}
		assert.Equal(t, want, total, "counter %s", name)
	}
	key := prefix + "time_to_recovery+queue=" + testQueue
	if len(recoveryBuckets) == 0 {
		assert.NotContains(t, snapshot.Histograms(), key)
		return
	}
	require.Contains(t, snapshot.Histograms(), key)
	counts := snapshot.Histograms()[key].Durations()
	for bucket, count := range counts {
		assert.Equal(t, recoveryBuckets[bucket], count, "recovery bucket %s", bucket)
	}
	for bucket, want := range recoveryBuckets {
		assert.Equal(t, want, counts[bucket], "recovery bucket %s", bucket)
	}
}

func TestProjectLifecycleMetrics(t *testing.T) {
	f := newFixture(t)
	const startedAtMs int64 = 1_700_000_000_000
	for _, step := range []struct {
		requestID int64
		degree    float64
		after     time.Duration
	}{
		{10, 0, 0},
		{11, 0.5, time.Minute},
		{12, 0.75, 8 * time.Minute},
		{13, 0, 11 * time.Minute},
		{14, 1, 16 * time.Minute},
		{15, 0, 2*time.Hour + 16*time.Minute},
	} {
		f.now = startedAtMs + step.after.Milliseconds()
		f.request(step.requestID, entity.RequestStateFailed)
		f.fact(step.requestID, "p", step.degree)
		f.complete(step.requestID)
		f.complete(step.requestID)
	}
	for _, requestID := range []int64{10, 11, 12, 13, 14} {
		_, err := f.deliver(f.controller, requestID)
		require.NoError(t, err)
	}
	assertProjectLifecycleMetrics(t, f, 2, 2, map[time.Duration]int64{10 * time.Minute: 1, 2 * time.Hour: 1})
}

func TestProjectRecoveryMetrics(t *testing.T) {
	for _, test := range []struct {
		recovery string
		reason   string
	}{
		{"explicit green", "project_fact"},
		{"repository green", "repository_green"},
		{"omitted baseline result", "baseline_unchanged"},
		{"failed full build", ""},
	} {
		t.Run(test.recovery, func(t *testing.T) {
			f := newFixture(t)
			f.request(10, entity.RequestStateFailed)
			f.fact(10, "p", 1)
			f.complete(10)
			f.now += (10 * time.Minute).Milliseconds()
			request := f.request(11, entity.RequestStateFailed)
			switch test.recovery {
			case "explicit green":
				f.fact(11, "p", 0)
			case "repository green":
				request.State = entity.RequestStateSucceeded
				request.BuildStrategy, request.BaseURI = entity.BuildStrategyFull, ""
				recorded := requestlog.NewRequestEventLog(request, entity.RequestEventProjectFactsRecorded, "all", nil)
				delete(f.logs, entity.FormatRequestID(request.ID)+":"+recorded.ID)
			case "failed full build":
				request.BuildStrategy, request.BaseURI = entity.BuildStrategyFull, ""
			}
			f.requests[request.ID] = request
			f.complete(request.ID)
			if test.recovery == "failed full build" {
				assertProjectLifecycleMetrics(t, f, 1, 0, nil)
			} else {
				assertProjectLifecycleMetrics(t, f, 1, 1, map[time.Duration]int64{10 * time.Minute: 1})
				key := "projecttrack_controller.project_lifecycle.recovered+queue=" + testQueue + ",reason=" + test.reason
				require.Contains(t, f.scope.Snapshot().Counters(), key)
				assert.Equal(t, int64(1), f.scope.Snapshot().Counters()[key].Value())
			}
		})
	}
}

func TestProjectLifecycleMetricsWaitForAcceptedWrites(t *testing.T) {
	for _, test := range []struct {
		write         string
		recovering    bool
		writeAccepted bool
		err           error
	}{
		{"summary create", false, false, assert.AnError},
		{"summary update", true, false, assert.AnError},
		{"index create", false, true, assert.AnError},
		{"index delete", true, true, assert.AnError},
		{"create conflict", false, false, storage.ErrAlreadyExists},
		{"update conflict", true, false, storage.ErrVersionMismatch},
	} {
		t.Run(test.write, func(t *testing.T) {
			f := newFixture(t)
			if test.recovering {
				f.request(9, entity.RequestStateFailed)
				f.fact(9, "p", 1)
				f.complete(9)
			}
			f.now += time.Minute.Milliseconds()
			f.request(10, entity.RequestStateFailed)
			degree := 1.0
			if test.recovering {
				degree = 0
			}
			f.fact(10, "p", degree)
			switch test.write {
			case "summary create", "create conflict":
				f.createSummary.After(f.summaries.EXPECT().Create(gomock.Any(), gomock.Any()).Return(test.err))
			case "summary update", "update conflict":
				f.updateSummary.After(f.summaries.EXPECT().Update(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(test.err))
			case "index create":
				f.createIndex.After(f.broken.EXPECT().Create(gomock.Any(), gomock.Any()).Return(test.err))
			case "index delete":
				f.deleteIndex.After(f.broken.EXPECT().Delete(gomock.Any(), gomock.Any()).Return(false, test.err))
			}
			_, err := f.deliver(f.controller, 10)
			if test.err == storage.ErrAlreadyExists {
				require.ErrorIs(t, err, storage.ErrVersionMismatch)
			} else {
				require.ErrorIs(t, err, test.err)
			}
			var broken, recovered int64
			var durations map[time.Duration]int64
			if test.recovering {
				broken = 1
			}
			if test.writeAccepted {
				if test.recovering {
					recovered, durations = 1, map[time.Duration]int64{time.Minute: 1}
				} else {
					broken = 1
				}
			}
			assertProjectLifecycleMetrics(t, f, broken, recovered, durations)
			if test.writeAccepted {
				f.now += (5 * time.Minute).Milliseconds()
			}
			f.complete(10)
			if test.recovering {
				assertProjectLifecycleMetrics(t, f, 1, 1, map[time.Duration]int64{time.Minute: 1})
			} else {
				assertProjectLifecycleMetrics(t, f, 1, 0, nil)
			}
		})
	}
}

func TestProjectRecoveryDurationBounds(t *testing.T) {
	for _, test := range []struct {
		name     string
		duration time.Duration
		bucket   time.Duration
	}{
		{"clock skew", -time.Minute, time.Minute},
		{"overflow", 60 * 24 * time.Hour, time.Duration(math.MaxInt64)},
	} {
		t.Run(test.name, func(t *testing.T) {
			f := newFixture(t)
			f.now = 1_700_000_000_000
			f.request(10, entity.RequestStateFailed)
			f.fact(10, "p", 1)
			f.complete(10)
			f.now += test.duration.Milliseconds()
			f.request(11, entity.RequestStateFailed)
			f.fact(11, "p", 0)
			f.complete(11)
			assertProjectLifecycleMetrics(t, f, 1, 1, map[time.Duration]int64{test.bucket: 1})
		})
	}
}

func TestTrackingDelayMetrics(t *testing.T) {
	for _, test := range []struct {
		name           string
		delay          time.Duration
		bucket         time.Duration
		withoutResults bool
	}{
		{"normal", 3 * time.Second, 5 * time.Second, false},
		{"clock skew", -time.Second, 5 * time.Millisecond, false},
		{"overflow", 5 * time.Hour, time.Duration(math.MaxInt64), false},
		{"analysis without project results", 3 * time.Second, 5 * time.Second, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			f := newFixture(t)
			f.now = 1_700_000_000_000
			request := f.request(10, entity.RequestStateFailed)
			if test.withoutResults {
				recorded := requestlog.NewRequestEventLog(request, entity.RequestEventProjectFactsRecorded, "all", nil)
				delete(f.logs, entity.FormatRequestID(request.ID)+":"+recorded.ID)
			} else {
				f.fact(10, "p", 1)
			}
			f.now += test.delay.Milliseconds()
			f.complete(10)
			f.now += time.Hour.Milliseconds()
			f.complete(10)
			key := "projecttrack_controller.process.tracking_delay+queue=" + testQueue
			require.Contains(t, f.scope.Snapshot().Histograms(), key)
			histogram := f.scope.Snapshot().Histograms()[key]
			assert.Equal(t, map[string]string{"queue": testQueue}, histogram.Tags())
			var samples int64
			for bucket, count := range histogram.Durations() {
				samples += count
				if count != 0 {
					assert.Equal(t, test.bucket, bucket)
				}
			}
			assert.Equal(t, int64(1), samples)
		})
	}
}

func TestTrackingDelayIncludesOrderingAndBatches(t *testing.T) {
	f := newFixture(t)
	f.request(10, entity.RequestStateFailed)
	for i := range _projectBatchSize + 1 {
		f.fact(10, fmt.Sprintf("p%04d", i), 1)
	}
	f.checkpoint = entity.ProjectTrackingState{RequestID: int64(9), Phase: entity.ProjectTrackingPhaseRefreshing, Version: 1}
	key := "projecttrack_controller.process.tracking_delay+queue=" + testQueue
	held, err := f.deliver(f.controller, 10)
	require.NoError(t, err)
	require.Equal(t, f.config.Stages.ProjectTrack.RecheckDelayMs, held)
	assert.NotContains(t, f.scope.Snapshot().Histograms(), key)
	f.now += time.Minute.Milliseconds()
	f.checkpoint.Phase = entity.ProjectTrackingPhaseFinalized
	held, err = f.deliver(f.controller, 10)
	require.NoError(t, err)
	require.Zero(t, held)
	assert.NotContains(t, f.scope.Snapshot().Histograms(), key)
	f.now += time.Minute.Milliseconds()
	f.complete(10)
	require.Contains(t, f.scope.Snapshot().Histograms(), key)
	assert.Equal(t, int64(1), f.scope.Snapshot().Histograms()[key].Durations()[2*time.Minute])
}

func TestTrackingDelayWaitsForFinalCheckpoint(t *testing.T) {
	f := newFixture(t)
	request := f.request(10, entity.RequestStateFailed)
	request.BuildStrategy = entity.BuildStrategyFull
	f.requests[request.ID] = request
	f.updateTracking.Times(0)
	failed := false
	f.tracking.EXPECT().Update(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, next entity.ProjectTrackingState, oldVersion, newVersion int32) error {
			if next.Phase == entity.ProjectTrackingPhaseFinalized && !failed {
				failed = true
				return assert.AnError
			}
			require.Equal(t, f.checkpoint.Version, oldVersion)
			next.Version = newVersion
			f.checkpoint = next
			return nil
		}).AnyTimes()
	f.now += time.Second.Milliseconds()
	_, err := f.deliver(f.controller, 10)
	require.ErrorIs(t, err, assert.AnError)
	key := "projecttrack_controller.process.tracking_delay+queue=" + testQueue
	assert.NotContains(t, f.scope.Snapshot().Histograms(), key)
	f.now += time.Second.Milliseconds()
	f.complete(10)
	f.complete(10)
	require.Contains(t, f.scope.Snapshot().Histograms(), key)
	assert.Equal(t, int64(1), f.scope.Snapshot().Histograms()[key].Durations()[2500*time.Millisecond])
}

func TestTrackingDelayOmitsSkippedAndAbandonedRequests(t *testing.T) {
	for _, scenario := range []string{"cancelled", "abandoned", "missing timestamp"} {
		t.Run(scenario, func(t *testing.T) {
			f := newFixture(t)
			request := f.request(10, entity.RequestStateFailed)
			switch scenario {
			case "cancelled":
				request.State = entity.RequestStateCancelled
				f.requests[request.ID] = request
			case "abandoned":
				clear(f.logs)
				abandoned := requestlog.NewRequestEventLog(request, entity.RequestEventProjectAnalysisAbandoned, "projects", nil)
				f.logs[entity.FormatRequestID(request.ID)+":"+abandoned.ID] = abandoned
				_, err := f.deliver(f.controller, 10)
				require.Error(t, err)
				_, err = f.deliver(f.recovery, 10)
				require.NoError(t, err)
			case "missing timestamp":
				completion := requestlog.NewRequestEventLog(request, entity.RequestEventProjectAnalysisCompleted, request.TerminalBuildID, nil)
				f.logs[entity.FormatRequestID(request.ID)+":"+completion.ID] = completion
			}
			if scenario != "abandoned" {
				f.complete(10)
			}
			assert.NotContains(t, f.scope.Snapshot().Histograms(), "projecttrack_controller.process.tracking_delay+queue="+testQueue)
		})
	}
}
