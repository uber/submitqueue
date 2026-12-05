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
	"sort"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/uber-go/tally"
	entityqueue "github.com/uber/submitqueue/platform/base/messagequeue"
	"github.com/uber/submitqueue/platform/consumer"
	consumermock "github.com/uber/submitqueue/platform/consumer/mock"
	stovepipemq "github.com/uber/submitqueue/stovepipe/core/messagequeue"
	"github.com/uber/submitqueue/stovepipe/core/requestlog"
	"github.com/uber/submitqueue/stovepipe/entity"
	"github.com/uber/submitqueue/stovepipe/extension/storage"
	storagemock "github.com/uber/submitqueue/stovepipe/extension/storage/mock"
	"go.uber.org/mock/gomock"
	"go.uber.org/zap"
)

const testQueue = "validation/main"

type fixture struct {
	createSummary, updateSummary, createIndex, deleteIndex, replaceIndex, updateTracking *gomock.Call
	t                                                                                    *testing.T
	mocks                                                                                *gomock.Controller
	controller                                                                           *Controller
	recovery                                                                             *DLQController
	store                                                                                *storagemock.MockStorage
	tracking                                                                             *storagemock.MockProjectTrackingStore
	summaries                                                                            *storagemock.MockProjectSummaryStore
	broken                                                                               *storagemock.MockBrokenProjectStore
	progress                                                                             entity.ProjectTrackingState
	projects                                                                             map[string]entity.ProjectSummary
	index                                                                                map[string]entity.BrokenProject
	facts                                                                                map[string]map[string]entity.ValidationFact
	requests                                                                             map[string]entity.Request
	logs                                                                                 map[string]entity.RequestLog
	now                                                                                  int64
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	f := &fixture{t: t, mocks: gomock.NewController(t), now: 1000,
		projects: map[string]entity.ProjectSummary{}, index: map[string]entity.BrokenProject{},
		facts: map[string]map[string]entity.ValidationFact{}, requests: map[string]entity.Request{}, logs: map[string]entity.RequestLog{}}
	factory := storagemock.NewMockFactory(f.mocks)
	f.store = storagemock.NewMockStorage(f.mocks)
	factory.EXPECT().For(storage.Config{QueueName: testQueue}).Return(f.store, nil).AnyTimes()
	f.controller = NewController(zap.NewNop().Sugar(), tally.NoopScope, factory, stovepipemq.TopicKeyProjectTrack, "projecttrack")
	f.controller.nowMs = func() int64 { return f.now }
	f.recovery = NewDLQController(zap.NewNop().Sugar(), tally.NoopScope, factory, "projecttrack_dlq", "projecttrack_dlq")
	f.recovery.controller.nowMs = f.controller.nowMs
	f.tracking = storagemock.NewMockProjectTrackingStore(f.mocks)
	f.summaries = storagemock.NewMockProjectSummaryStore(f.mocks)
	f.broken = storagemock.NewMockBrokenProjectStore(f.mocks)
	facts := storagemock.NewMockValidationFactStore(f.mocks)
	requests := storagemock.NewMockRequestStore(f.mocks)
	logs := storagemock.NewMockRequestLogStore(f.mocks)
	f.store.EXPECT().GetProjectTrackingStore().Return(f.tracking).AnyTimes()
	f.store.EXPECT().GetProjectSummaryStore().Return(f.summaries).AnyTimes()
	f.store.EXPECT().GetBrokenProjectStore().Return(f.broken).AnyTimes()
	f.store.EXPECT().GetValidationFactStore().Return(facts).AnyTimes()
	f.store.EXPECT().GetRequestStore().Return(requests).AnyTimes()
	f.store.EXPECT().GetRequestLogStore().Return(logs).AnyTimes()

	f.tracking.EXPECT().Get(gomock.Any()).DoAndReturn(func(context.Context) (entity.ProjectTrackingState, error) {
		if f.progress.Version == 0 {
			return entity.ProjectTrackingState{}, storage.ErrNotFound
		}
		return f.progress, nil
	}).AnyTimes()
	f.tracking.EXPECT().Create(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, s entity.ProjectTrackingState) error {
		if f.progress.Version != 0 {
			return storage.ErrAlreadyExists
		}
		require.NoError(t, s.Validate())
		f.progress = s
		return nil
	}).AnyTimes()
	f.updateTracking = f.tracking.EXPECT().Update(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, s entity.ProjectTrackingState, old, next int32) error {
		if f.progress.Version != old {
			return storage.ErrVersionMismatch
		}
		s.Version = next
		require.NoError(t, s.Validate())
		f.progress = s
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
	f.replaceIndex = f.broken.EXPECT().Replace(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, e entity.BrokenProject, opening string) (bool, error) {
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
	facts.EXPECT().Get(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, uri, p string) (entity.ValidationFact, error) {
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
	requests.EXPECT().Get(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, r string) (entity.Request, error) {
		request, ok := f.requests[r]
		if !ok {
			return entity.Request{}, storage.ErrNotFound
		}
		return request, nil
	}).AnyTimes()
	logs.EXPECT().Get(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, r, key string) (entity.RequestLog, error) {
		log, ok := f.logs[r+":"+key]
		if !ok {
			return entity.RequestLog{}, storage.ErrNotFound
		}
		return log, nil
	}).AnyTimes()
	return f
}

func (f *fixture) request(id string, state entity.RequestState) entity.Request {
	f.t.Helper()
	r := entity.Request{ID: id, Queue: testQueue, URI: "commit/" + id, State: state, TerminalBuildID: "build/" + id}
	f.requests[id] = r
	f.facts[r.URI] = map[string]entity.ValidationFact{}
	log := requestlog.NewRequestEventLog(r, entity.RequestEventProjectAnalysisCompleted, r.TerminalBuildID, nil)
	f.logs[id+":"+log.ID] = log
	return r
}

func (f *fixture) fact(requestID, project string, degree float64) {
	f.t.Helper()
	r := f.requests[requestID]
	f.facts[r.URI][project] = entity.ValidationFact{URI: r.URI, RequestID: requestID, Project: project, Degree: degree, CreatedAt: 100}
}

func (f *fixture) deliver(controller consumer.Controller, requestID string) (int64, error) {
	f.t.Helper()
	payload, err := stovepipemq.Marshal(&stovepipemq.ProjectTrack{QueueName: testQueue, RequestId: requestID})
	require.NoError(f.t, err)
	d := consumermock.NewMockDelivery(f.mocks)
	d.EXPECT().Message().Return(entityqueue.Message{ID: "job/" + requestID, Tenant: testQueue, PartitionKey: testQueue, Payload: payload})
	held := int64(-1)
	d.EXPECT().Hold(gomock.Any()).Do(func(delay int64) { held = delay }).MaxTimes(1)
	err = controller.Process(context.Background(), d)
	return held, err
}

func (f *fixture) complete(requestID string) {
	f.t.Helper()
	for range 10 {
		held, err := f.deliver(f.controller, requestID)
		require.NoError(f.t, err)
		if held == -1 {
			require.Equal(f.t, entity.ProjectTrackingPhaseCompleted, f.progress.Phase)
			return
		}
		require.Zero(f.t, held)
	}
	require.FailNow(f.t, "project tracking did not finish")
}
