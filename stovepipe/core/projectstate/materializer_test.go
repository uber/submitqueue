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

package projectstate

import (
	"context"
	"fmt"
	"math"
	"sort"
	"strconv"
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
	materializer      Materializer
	stores            *storagemock.MockStorage
	queue             entity.Queue
	facts             map[string][]entity.ValidationFact
	history           map[string]entity.ProjectFailure
	summaries         map[string]entity.ProjectSummary
	failures          map[string]error
	beforeCreate      func()
	beforeUpdate      func()
	factPageLimit     int
	broken            map[entity.BrokenProject]bool
	beforeIndexCreate func()
	beforeIndexDelete func()
}

func newProjectStateFixture(t *testing.T) *projectStateFixture {
	t.Helper()
	ctrl := gomock.NewController(t)
	f := &projectStateFixture{
		materializer: NewMaterializer(tally.NoopScope), stores: storagemock.NewMockStorage(ctrl),
		queue: entity.Queue{Name: "queue"}, facts: map[string][]entity.ValidationFact{},
		history: map[string]entity.ProjectFailure{}, summaries: map[string]entity.ProjectSummary{}, failures: map[string]error{},
	}
	f.broken = map[entity.BrokenProject]bool{}
	index := storagemock.NewMockBrokenProjectStore(ctrl)
	f.stores.EXPECT().GetBrokenProjectStore().Return(index).AnyTimes()
	index.EXPECT().Create(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, entry entity.BrokenProject) error {
		if err := f.failures["index/create"]; err != nil {
			return err
		}
		if hook := f.beforeIndexCreate; hook != nil {
			f.beforeIndexCreate = nil
			hook()
		}
		if f.broken[entry] {
			return storage.ErrAlreadyExists
		}
		f.broken[entry] = true
		return nil
	}).AnyTimes()
	index.EXPECT().Delete(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, entry entity.BrokenProject) error {
		if err := f.failures["index/delete"]; err != nil {
			return err
		}
		if hook := f.beforeIndexDelete; hook != nil {
			f.beforeIndexDelete = nil
			hook()
		}
		delete(f.broken, entry)
		return nil
	}).AnyTimes()

	queues := storagemock.NewMockQueueStore(ctrl)
	facts := storagemock.NewMockValidationFactStore(ctrl)
	history := storagemock.NewMockProjectFailureStore(ctrl)
	summaries := storagemock.NewMockProjectSummaryStore(ctrl)
	f.stores.EXPECT().GetQueueStore().Return(queues).AnyTimes()
	f.stores.EXPECT().GetValidationFactStore().Return(facts).AnyTimes()
	f.stores.EXPECT().GetProjectFailureStore().Return(history).AnyTimes()
	f.stores.EXPECT().GetProjectSummaryStore().Return(summaries).AnyTimes()
	queues.EXPECT().Get(gomock.Any(), "queue").DoAndReturn(func(context.Context, string) (entity.Queue, error) { return f.queue, f.failures["queue/get"] }).AnyTimes()
	facts.EXPECT().ListProjects(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, uri, after string, limit int) ([]entity.ValidationFact, error) {
		if err := f.failures["facts/list"]; err != nil {
			return nil, err
		}
		var page []entity.ValidationFact
		for _, fact := range f.facts[uri] {
			if fact.Project > after {
				page = append(page, fact)
			}
		}
		sort.Slice(page, func(i, j int) bool { return page[i].Project < page[j].Project })
		if f.factPageLimit > 0 {
			limit = min(limit, f.factPageLimit)
		}
		return page[:min(len(page), limit)], nil
	}).AnyTimes()
	history.EXPECT().Create(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, entry entity.ProjectFailure) error {
		if err := f.failures["history/create"]; err != nil {
			return err
		}
		key := fmt.Sprintf("%s/%s", entry.Project, entry.RequestID)
		if _, exists := f.history[key]; exists {
			return storage.ErrAlreadyExists
		}
		f.history[key] = entry
		return nil
	}).AnyTimes()
	history.EXPECT().List(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, project, afterRequestID string, limit int) ([]entity.ProjectFailure, error) {
		if err := f.failures["history/list"]; err != nil {
			return nil, err
		}
		var after int64
		if afterRequestID != "" {
			after, _ = strconv.ParseInt(afterRequestID, 10, 64)
		}
		var page []entity.ProjectFailure
		for _, entry := range f.history {
			order, _ := strconv.ParseInt(entry.RequestID, 10, 64)
			if entry.Project == project && order > after {
				page = append(page, entry)
			}
		}
		sort.Slice(page, func(i, j int) bool {
			a, _ := strconv.ParseInt(page[i].RequestID, 10, 64)
			b, _ := strconv.ParseInt(page[j].RequestID, 10, 64)
			return a < b
		})
		return page[:min(len(page), limit)], nil
	}).AnyTimes()

	summaries.EXPECT().Get(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, project string) (entity.ProjectSummary, error) {
		if err := f.failures["summary/get"]; err != nil {
			return entity.ProjectSummary{}, err
		}
		summary, exists := f.summaries[project]
		if !exists {
			return summary, storage.ErrNotFound
		}
		return summary, nil
	}).AnyTimes()
	summaries.EXPECT().Create(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, summary entity.ProjectSummary) error {
		if err := f.failures["summary/create"]; err != nil {
			return err
		}
		if hook := f.beforeCreate; hook != nil {
			f.beforeCreate = nil
			hook()
		}
		if _, exists := f.summaries[summary.Project]; exists {
			return storage.ErrAlreadyExists
		}
		f.summaries[summary.Project] = summary
		return nil
	}).AnyTimes()
	summaries.EXPECT().Update(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, summary entity.ProjectSummary, oldVersion, newVersion int32) error {
		if err := f.failures["summary/update"]; err != nil {
			return err
		}
		if hook := f.beforeUpdate; hook != nil {
			f.beforeUpdate = nil
			hook()
		}
		current, exists := f.summaries[summary.Project]
		if !exists || current.Version != oldVersion {
			return storage.ErrVersionMismatch
		}
		summary.Version = newVersion
		f.summaries[summary.Project] = summary
		return nil
	}).AnyTimes()
	return f
}

func (f *projectStateFixture) request(requestID string, degree float64) entity.Request {
	request := entity.Request{ID: requestID, Queue: "queue", URI: "git://repo/" + requestID, State: entity.RequestStateFailed}
	order, _ := strconv.ParseInt(requestID, 10, 64)
	f.facts[request.URI] = []entity.ValidationFact{{Project: "service", URI: request.URI, RequestID: requestID, Degree: degree, CreatedAt: order * 1000}}
	return request
}

func TestProjectSummaryOutOfOrderFacts(t *testing.T) {
	for _, order := range [][]int{{0, 1, 2, 3}, {0, 2, 3, 1}, {3, 2, 1, 0}, {3, 0, 2, 1}, {1, 3, 0, 2}, {2, 1, 3, 0}} {
		t.Run(fmt.Sprint(order), func(t *testing.T) {
			f := newProjectStateFixture(t)
			requests := []entity.Request{f.request("101", 1), f.request("104", 0), f.request("105", 0.5), f.request("106", 1)}
			for _, i := range order {
				require.NoError(t, f.materializer.MaterializeRequest(context.Background(), f.stores, requests[i]))
			}
			summary := f.summaries["service"]
			assert.Equal(t, "106", summary.RequestID)
			assert.Equal(t, "105", summary.FirstBrokenRequestID)
			assert.EqualValues(t, 105000, summary.BrokenSinceMs)
			assert.EqualValues(t, 1, summary.Degree)
			version := summary.Version
			require.NoError(t, f.materializer.MaterializeRequest(context.Background(), f.stores, requests[0]))
			assert.Equal(t, version, f.summaries["service"].Version)
		})
	}
}

func TestRepositoryGreenUsesRetainedFirstFailure(t *testing.T) {
	f := newProjectStateFixture(t)
	ctx := context.Background()
	for _, id := range []string{"101", "106", "105"} {
		require.NoError(t, f.materializer.MaterializeRequest(ctx, f.stores, f.request(id, 1)))
	}
	f.queue.LastGreenRequestID = "104"
	require.NoError(t, f.materializer.MaterializeRequest(ctx, f.stores, f.request("106", 1)))
	summary := f.summaries["service"]
	assert.Equal(t, "106", summary.RequestID)
	assert.Equal(t, "105", summary.FirstBrokenRequestID)
	assert.EqualValues(t, 105000, summary.BrokenSinceMs)
	f.queue.LastGreenRequestID = "107"
	require.NoError(t, f.materializer.MaterializeRequest(ctx, f.stores, f.request("106", 1)))
	assert.Equal(t, "106", f.summaries["service"].RequestID)
	assert.EqualValues(t, 1, f.summaries["service"].Degree)
}

func TestExplicitGreenClosesProject(t *testing.T) {
	f := newProjectStateFixture(t)
	ctx := context.Background()
	require.NoError(t, f.materializer.MaterializeRequest(ctx, f.stores, f.request("9", 1)))
	require.NoError(t, f.materializer.MaterializeRequest(ctx, f.stores, f.request("10", 0)))
	require.NoError(t, f.materializer.MaterializeRequest(ctx, f.stores, f.request("9", 1)))
	summary := f.summaries["service"]
	assert.Equal(t, "10", summary.RequestID)
	assert.Zero(t, summary.Degree)
	assert.Empty(t, summary.FirstBrokenRequestID)
	assert.Zero(t, summary.BrokenSinceMs)
}

func TestProjectSummaryWriteRaces(t *testing.T) {
	for _, operation := range []string{"create", "update"} {
		t.Run(operation, func(t *testing.T) {
			f := newProjectStateFixture(t)
			ctx := context.Background()
			if operation == "update" {
				require.NoError(t, f.materializer.MaterializeRequest(ctx, f.stores, f.request("1", 1)))
			}
			older := f.request("2", 0)
			newer := f.request("3", 1)
			hook := func() { require.NoError(t, f.materializer.MaterializeRequest(ctx, f.stores, newer)) }
			if operation == "create" {
				f.beforeCreate = hook
			} else {
				f.beforeUpdate = hook
			}
			require.NoError(t, f.materializer.MaterializeRequest(ctx, f.stores, older))
			assert.Equal(t, "3", f.summaries["service"].RequestID)
			assert.Equal(t, "3", f.summaries["service"].FirstBrokenRequestID)
		})
	}
}

func TestProjectSummaryRetry(t *testing.T) {
	for _, operation := range []string{"queue/get", "facts/list", "history/create", "history/list", "summary/get", "summary/create", "summary/update"} {
		t.Run(operation, func(t *testing.T) {
			f := newProjectStateFixture(t)
			ctx := context.Background()
			if operation == "summary/update" {
				require.NoError(t, f.materializer.MaterializeRequest(ctx, f.stores, f.request("1", 0)))
			}
			request := f.request("2", 1)
			f.failures[operation] = assert.AnError
			require.ErrorIs(t, f.materializer.MaterializeRequest(ctx, f.stores, request), assert.AnError)
			delete(f.failures, operation)
			require.NoError(t, f.materializer.MaterializeRequest(ctx, f.stores, request))
			assert.Equal(t, "2", f.summaries["service"].FirstBrokenRequestID)
		})
	}
}

func TestProjectFactPagination(t *testing.T) {
	for _, limit := range []int{1, projectPageSize} {
		t.Run(fmt.Sprint(limit), func(t *testing.T) {
			f := newProjectStateFixture(t)
			f.factPageLimit = limit
			request := f.request("1", 1)
			f.facts[request.URI] = nil
			for i := 0; i < projectPageSize+1; i++ {
				f.facts[request.URI] = append(f.facts[request.URI], entity.ValidationFact{Project: fmt.Sprint(i), URI: request.URI, RequestID: request.ID, Degree: 1, CreatedAt: 1000})
			}
			require.NoError(t, f.materializer.MaterializeRequest(context.Background(), f.stores, request))
			assert.Len(t, f.summaries, projectPageSize+1)
		})
	}
}

func TestProjectSummaryRejectsInvalidFacts(t *testing.T) {
	for _, mutate := range []func(*entity.ValidationFact){
		func(f *entity.ValidationFact) { f.RequestID = "2" },
		func(f *entity.ValidationFact) { f.URI = "wrong" },
		func(f *entity.ValidationFact) { f.Degree = math.NaN() },
		func(f *entity.ValidationFact) { f.CreatedAt = 0 },
	} {
		f := newProjectStateFixture(t)
		request := f.request("1", 1)
		mutate(&f.facts[request.URI][0])
		require.Error(t, f.materializer.MaterializeRequest(context.Background(), f.stores, request))
		assert.Empty(t, f.summaries)
	}
	f := newProjectStateFixture(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	require.ErrorIs(t, f.materializer.MaterializeRequest(ctx, f.stores, entity.Request{}), context.Canceled)
}

func TestLateGreenSurvivesConcurrentFailure(t *testing.T) {
	f := newProjectStateFixture(t)
	ctx := context.Background()
	require.NoError(t, f.materializer.MaterializeRequest(ctx, f.stores, f.request("101", 1)))
	require.NoError(t, f.materializer.MaterializeRequest(ctx, f.stores, f.request("105", 1)))
	green := f.request("104", 0)
	newer := f.request("106", 1)
	f.beforeUpdate = func() { require.NoError(t, f.materializer.MaterializeRequest(ctx, f.stores, green)) }
	require.NoError(t, f.materializer.MaterializeRequest(ctx, f.stores, newer))
	summary := f.summaries["service"]
	assert.Equal(t, "106", summary.RequestID)
	assert.Equal(t, "104", summary.LastGreenRequestID)
	assert.Equal(t, "105", summary.FirstBrokenRequestID)
}

func TestBrokenProjectIndexTracksLatestSource(t *testing.T) {
	f := newProjectStateFixture(t)
	ctx := context.Background()
	for _, id := range []string{"101", "105", "106"} {
		require.NoError(t, f.materializer.MaterializeRequest(ctx, f.stores, f.request(id, 1)))
	}
	assert.Equal(t, map[entity.BrokenProject]bool{{Project: "service", RequestID: "106"}: true}, f.broken)
	assert.Equal(t, "101", f.summaries["service"].FirstBrokenRequestID)
	f.queue.LastGreenRequestID = "104"
	require.NoError(t, f.materializer.MaterializeRequest(ctx, f.stores, f.request("101", 1)))
	assert.Equal(t, "105", f.summaries["service"].FirstBrokenRequestID)
	assert.Equal(t, map[entity.BrokenProject]bool{{Project: "service", RequestID: "106"}: true}, f.broken)
	require.NoError(t, f.materializer.MaterializeRequest(ctx, f.stores, f.request("107", 0)))
	require.Empty(t, f.broken)
	require.NoError(t, f.materializer.MaterializeRequest(ctx, f.stores, f.request("106", 1)))
	require.Empty(t, f.broken)
}

func TestBrokenProjectIndexRepairsRetry(t *testing.T) {
	f := newProjectStateFixture(t)
	ctx := context.Background()
	request := f.request("1", 1)
	f.failures["index/create"] = assert.AnError
	require.ErrorIs(t, f.materializer.MaterializeRequest(ctx, f.stores, request), assert.AnError)
	version := f.summaries["service"].Version
	delete(f.failures, "index/create")
	require.NoError(t, f.materializer.MaterializeRequest(ctx, f.stores, request))
	assert.Equal(t, version, f.summaries["service"].Version)
	assert.True(t, f.broken[entity.BrokenProject{Project: "service", RequestID: "1"}])
}

func TestBrokenProjectIndexWriteRaces(t *testing.T) {
	t.Run("late create after project green", func(t *testing.T) {
		f := newProjectStateFixture(t)
		ctx := context.Background()
		older := f.request("1", 1)
		green := f.request("2", 0)
		f.beforeIndexCreate = func() { require.NoError(t, f.materializer.MaterializeRequest(ctx, f.stores, green)) }
		require.NoError(t, f.materializer.MaterializeRequest(ctx, f.stores, older))
		require.Empty(t, f.broken)
	})
	t.Run("old cleanup cannot delete newer failure", func(t *testing.T) {
		f := newProjectStateFixture(t)
		ctx := context.Background()
		require.NoError(t, f.materializer.MaterializeRequest(ctx, f.stores, f.request("1", 1)))
		green := f.request("2", 0)
		newer := f.request("3", 1)
		f.beforeIndexDelete = func() { require.NoError(t, f.materializer.MaterializeRequest(ctx, f.stores, newer)) }
		require.NoError(t, f.materializer.MaterializeRequest(ctx, f.stores, green))
		assert.Equal(t, map[entity.BrokenProject]bool{{Project: "service", RequestID: "3"}: true}, f.broken)
	})
}
