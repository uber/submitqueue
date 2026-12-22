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

package issuelog

import (
	"context"
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/uber-go/tally"
	"github.com/uber/submitqueue/platform/metrics"
	"github.com/uber/submitqueue/stovepipe/entity"
	"github.com/uber/submitqueue/stovepipe/extension/storage"
	storagemock "github.com/uber/submitqueue/stovepipe/extension/storage/mock"
	"go.uber.org/mock/gomock"
)

type logKey struct {
	task, unit, build string
	event             entity.IssueEvent
}

type materializerFixture struct {
	acceptedRequests           map[int64]entity.RequestSummary
	entries                    map[entity.IssueLogByAcceptance]bool
	requestSummaries           map[string]entity.RequestIssueSummary
	m                          Materializer
	stores                     *storagemock.MockStorage
	logs                       map[logKey]entity.IssueLog
	summary                    entity.IssueSummary
	openIssue                  entity.OpenIssue
	failures                   map[string]error
	beforeCreate, beforeUpdate func()
	beforeOpenIssueGet         func()
	beforeOpenIssueWrite       func()
	openIssueDeletes           int
}

func newMaterializerFixture(t *testing.T) *materializerFixture {
	t.Helper()
	ctrl := gomock.NewController(t)
	f := &materializerFixture{requestSummaries: map[string]entity.RequestIssueSummary{}, m: NewMaterializer(tally.NoopScope), stores: storagemock.NewMockStorage(ctrl),
		logs: make(map[logKey]entity.IssueLog), failures: make(map[string]error)}
	f.acceptedRequests = map[int64]entity.RequestSummary{
		9:  {RequestID: int64(9), AcceptedAtMs: 100},
		10: {RequestID: int64(10), AcceptedAtMs: 200},
		11: {RequestID: int64(11), AcceptedAtMs: 300},
	}
	f.entries = make(map[entity.IssueLogByAcceptance]bool)
	requests := storagemock.NewMockRequestSummaryStore(ctrl)
	f.stores.EXPECT().GetRequestSummaryStore().Return(requests).AnyTimes()
	requests.EXPECT().Get(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, id int64) (entity.RequestSummary, error) {
		if err := f.failures["acceptance/get"]; err != nil {
			return entity.RequestSummary{}, err
		}
		request, ok := f.acceptedRequests[id]
		if !ok {
			return entity.RequestSummary{}, storage.ErrNotFound
		}
		return request, nil
	}).AnyTimes()
	entriesStore := storagemock.NewMockIssueLogByAcceptanceStore(ctrl)
	f.stores.EXPECT().GetIssueLogByAcceptanceStore().Return(entriesStore).AnyTimes()
	entriesStore.EXPECT().Create(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, entry entity.IssueLogByAcceptance) error {
		step := "acceptance/create-nonempty-task"
		if entry.TaskID == "" {
			step = "acceptance/create-empty-task"
		}
		if err := f.failures[step]; err != nil {
			return err
		}
		// Every published entry must have a durable selected source.
		if entry.TaskID != "" {
			require.Contains(t, f.requestSummaries, entity.FormatRequestID(entry.RequestID)+":"+entry.TaskID+":"+entry.UnitID)
		}
		if f.entries[entry] {
			return storage.ErrAlreadyExists
		}
		f.entries[entry] = true
		return nil
	}).AnyTimes()
	requestSummaries := storagemock.NewMockRequestIssueSummaryStore(ctrl)
	f.stores.EXPECT().GetRequestIssueSummaryStore().Return(requestSummaries).AnyTimes()
	requestSummaries.EXPECT().Get(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, req int64, task, unit string) (entity.RequestIssueSummary, error) {
		if err := f.failures["request-summary/get"]; err != nil {
			return entity.RequestIssueSummary{}, err
		}
		result, ok := f.requestSummaries[entity.FormatRequestID(req)+":"+task+":"+unit]
		if !ok {
			return entity.RequestIssueSummary{}, storage.ErrNotFound
		}
		return result, nil
	}).AnyTimes()
	requestSummaries.EXPECT().Create(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, result entity.RequestIssueSummary) error {
		if err := f.failures["request-summary/create"]; err != nil {
			return err
		}
		key := entity.FormatRequestID(result.RequestID) + ":" + result.TaskID + ":" + result.UnitID
		if _, ok := f.requestSummaries[key]; ok {
			return storage.ErrAlreadyExists
		}
		f.requestSummaries[key] = result
		return nil
	}).AnyTimes()
	requestSummaries.EXPECT().Update(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, result entity.RequestIssueSummary, oldVersion, newVersion int32) error {
		if err := f.failures["request-summary/update"]; err != nil {
			return err
		}
		key := entity.FormatRequestID(result.RequestID) + ":" + result.TaskID + ":" + result.UnitID
		current, ok := f.requestSummaries[key]
		if !ok || current.Version != oldVersion {
			return storage.ErrVersionMismatch
		}
		result.Version = newVersion
		f.requestSummaries[key] = result
		return nil
	}).AnyTimes()
	logs := storagemock.NewMockIssueLogStore(ctrl)
	summaries := storagemock.NewMockIssueSummaryStore(ctrl)
	openIssues := storagemock.NewMockOpenIssueStore(ctrl)
	builds := storagemock.NewMockBuildStore(ctrl)
	f.stores.EXPECT().GetIssueLogStore().Return(logs).AnyTimes()
	f.stores.EXPECT().GetIssueSummaryStore().Return(summaries).AnyTimes()
	f.stores.EXPECT().GetOpenIssueStore().Return(openIssues).AnyTimes()
	f.stores.EXPECT().GetBuildStore().Return(builds).AnyTimes()
	logs.EXPECT().Create(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, log entity.IssueLog) error {
		if err := f.failures["log/create"]; err != nil {
			return err
		}
		key := logKey{log.TaskID, log.UnitID, log.BuildID, log.Event}
		if _, ok := f.logs[key]; ok {
			return storage.ErrAlreadyExists
		}
		f.logs[key] = log
		return nil
	}).AnyTimes()
	logs.EXPECT().Get(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, task, unit, build string, event entity.IssueEvent) (entity.IssueLog, error) {
		if err := f.failures["log/get"]; err != nil {
			return entity.IssueLog{}, err
		}
		log, ok := f.logs[logKey{task, unit, build, event}]
		if !ok {
			return entity.IssueLog{}, storage.ErrNotFound
		}
		return log, nil
	}).AnyTimes()
	builds.EXPECT().Get(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, buildID string) (entity.Build, error) {
		if err := f.failures["build/get"]; err != nil {
			return entity.Build{}, err
		}
		requestID, ok := map[string]int64{"build/z": 9, "build/a": 10, "build/m": 11}[buildID]
		if !ok {
			return entity.Build{}, storage.ErrNotFound
		}
		return entity.Build{ID: buildID, RequestID: requestID, Version: 1}, nil
	}).AnyTimes()
	summaries.EXPECT().Get(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(func(context.Context, string, string) (entity.IssueSummary, error) {
		if err := f.failures["summary/get"]; err != nil {
			return entity.IssueSummary{}, err
		}
		if f.summary.Version == 0 {
			return entity.IssueSummary{}, storage.ErrNotFound
		}
		return f.summary, nil
	}).AnyTimes()
	summaries.EXPECT().Create(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, summary entity.IssueSummary) error {
		if f.beforeCreate != nil {
			hook := f.beforeCreate
			f.beforeCreate = nil
			hook()
		}
		if err := f.failures["summary/create"]; err != nil {
			return err
		}
		if f.summary.Version != 0 {
			return storage.ErrAlreadyExists
		}
		require.Equal(t, summary.ChangedAtMs, f.logs[logKey{summary.TaskID, summary.UnitID, summary.BuildID, entity.IssueEvent(summary.Status)}].TimestampMs)
		f.summary = summary
		return nil
	}).AnyTimes()
	summaries.EXPECT().Update(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, summary entity.IssueSummary, oldVersion, newVersion int32) error {
		if f.beforeUpdate != nil {
			hook := f.beforeUpdate
			f.beforeUpdate = nil
			hook()
		}
		if err := f.failures["summary/update"]; err != nil {
			return err
		}
		if f.summary.Version != oldVersion {
			return storage.ErrVersionMismatch
		}
		require.Equal(t, oldVersion, summary.Version)
		summary.Version = newVersion
		f.summary = summary
		return nil
	}).AnyTimes()
	openIssues.EXPECT().Get(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(func(context.Context, string, string) (entity.OpenIssue, error) {
		if f.beforeOpenIssueGet != nil {
			hook := f.beforeOpenIssueGet
			f.beforeOpenIssueGet = nil
			hook()
		}
		if err := f.failures["open_issue/get"]; err != nil {
			return entity.OpenIssue{}, err
		}
		if f.openIssue.TaskID == "" {
			return entity.OpenIssue{}, storage.ErrNotFound
		}
		return f.openIssue, nil
	}).AnyTimes()
	runOpenIssueWriteHook := func() {
		if f.beforeOpenIssueWrite != nil {
			hook := f.beforeOpenIssueWrite
			f.beforeOpenIssueWrite = nil
			hook()
		}
	}
	openIssues.EXPECT().Create(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, issue entity.OpenIssue) error {
		runOpenIssueWriteHook()
		if err := f.failures["open_issue/create"]; err != nil {
			return err
		}
		if f.openIssue.TaskID != "" {
			return storage.ErrAlreadyExists
		}
		f.openIssue = issue
		return nil
	}).AnyTimes()
	openIssues.EXPECT().Replace(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, issue entity.OpenIssue, expected string) (bool, error) {
		runOpenIssueWriteHook()
		if err := f.failures["open_issue/replace"]; err != nil {
			return false, err
		}
		if f.openIssue.TaskID == "" || f.openIssue.FirstSeenBuildID != expected {
			return false, nil
		}
		f.openIssue = issue
		return true, nil
	}).AnyTimes()
	openIssues.EXPECT().Delete(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, issue entity.OpenIssue) (bool, error) {
		f.openIssueDeletes++
		runOpenIssueWriteHook()
		if err := f.failures["open_issue/delete"]; err != nil {
			return false, err
		}
		if f.openIssue != issue {
			return false, nil
		}
		f.openIssue = entity.OpenIssue{}
		return true, nil
	}).AnyTimes()
	return f
}

func testIssueLog(build string, status entity.IssueStatus) entity.IssueLog {
	return entity.IssueLog{TaskID: "validation", UnitID: "unit", BuildID: build, Event: entity.IssueEvent(status), TimestampMs: 1000}
}

func TestMaterializerOpenCloseReopenAndReplay(t *testing.T) {
	f := newMaterializerFixture(t)
	opened := testIssueLog("build/z", entity.IssueStatusOpen)
	closed := testIssueLog("build/a", entity.IssueStatusClosed)
	reopened := testIssueLog("build/m", entity.IssueStatusOpen)
	for _, step := range []struct {
		log     entity.IssueLog
		opening string
		status  entity.IssueStatus
		version int32
	}{
		{opened, opened.BuildID, entity.IssueStatusOpen, 1},
		{closed, opened.BuildID, entity.IssueStatusClosed, 2},
		{opened, opened.BuildID, entity.IssueStatusClosed, 2},
		{reopened, reopened.BuildID, entity.IssueStatusOpen, 3},
		{closed, opened.BuildID, entity.IssueStatusOpen, 3},
		{reopened, reopened.BuildID, entity.IssueStatusOpen, 3},
	} {
		require.NoError(t, f.m.PersistLog(context.Background(), f.stores, step.log, step.opening))
		require.Equal(t, step.status, f.summary.Status)
		require.Equal(t, step.version, f.summary.Version)
		if step.status == entity.IssueStatusClosed {
			require.Empty(t, f.openIssue)
		} else {
			require.Equal(t, f.summary.FirstSeenBuildID, f.openIssue.FirstSeenBuildID)
		}
	}
	require.Equal(t, int64(11), f.summary.RequestID)
	require.Equal(t, reopened.BuildID, f.summary.FirstSeenBuildID)
	require.Len(t, f.logs, 3)
}

func TestMaterializerCloseWinsWithinRequest(t *testing.T) {
	for _, closeFirst := range []bool{false, true} {
		name := "opening first"
		if closeFirst {
			name = "closing first"
		}
		t.Run(name, func(t *testing.T) {
			f := newMaterializerFixture(t)
			opened := testIssueLog("build/z", entity.IssueStatusOpen)
			closed := testIssueLog("build/z", entity.IssueStatusClosed)
			logs := []entity.IssueLog{opened, closed}
			if closeFirst {
				logs = []entity.IssueLog{closed, opened}
			}
			for _, log := range logs {
				require.NoError(t, f.m.PersistLog(context.Background(), f.stores, log, opened.BuildID))
			}
			require.Equal(t, entity.IssueStatusClosed, f.summary.Status)
			require.Equal(t, int64(9), f.summary.RequestID)
			require.Equal(t, opened.BuildID, f.summary.FirstSeenBuildID)
		})
	}
}

func TestMaterializerRepairsProjectionAfterFailure(t *testing.T) {
	for _, step := range []string{"summary/create", "summary/update"} {
		t.Run(step, func(t *testing.T) {
			f := newMaterializerFixture(t)
			log := testIssueLog("build/z", entity.IssueStatusOpen)
			opening := log.BuildID
			if step == "summary/update" {
				require.NoError(t, f.m.PersistLog(context.Background(), f.stores, log, opening))
				log = testIssueLog("build/a", entity.IssueStatusClosed)
			}
			f.failures[step] = assert.AnError
			require.ErrorIs(t, f.m.PersistLog(context.Background(), f.stores, log, opening), assert.AnError)
			delete(f.failures, step)
			retry := log
			retry.TimestampMs = 9999
			require.NoError(t, f.m.PersistLog(context.Background(), f.stores, retry, opening))
			require.Equal(t, log.TimestampMs, f.summary.ChangedAtMs)
			require.Equal(t, log.BuildID, f.summary.BuildID)
		})
	}
}

func TestMaterializerReloadsConcurrentWinner(t *testing.T) {
	for _, step := range []string{"create", "update"} {
		t.Run(step, func(t *testing.T) {
			f := newMaterializerFixture(t)
			opened := testIssueLog("build/z", entity.IssueStatusOpen)
			incoming := testIssueLog("build/a", entity.IssueStatusClosed)
			winner := testIssueLog("build/m", entity.IssueStatusOpen)
			if step == "create" {
				f.beforeCreate = func() { require.NoError(t, f.m.PersistLog(context.Background(), f.stores, winner, winner.BuildID)) }
			} else {
				require.NoError(t, f.m.PersistLog(context.Background(), f.stores, opened, opened.BuildID))
				f.beforeUpdate = func() { require.NoError(t, f.m.PersistLog(context.Background(), f.stores, winner, winner.BuildID)) }
			}
			require.NoError(t, f.m.PersistLog(context.Background(), f.stores, incoming, opened.BuildID))
			require.Equal(t, winner.BuildID, f.summary.BuildID)
			require.Equal(t, winner.BuildID, f.summary.FirstSeenBuildID)
			require.Equal(t, entity.IssueStatusOpen, f.summary.Status)
		})
	}
}

func TestMaterializerReturnsStorageErrors(t *testing.T) {
	for _, step := range []string{"log/create", "log/get", "build/get", "summary/get", "summary/create", "summary/update"} {
		t.Run(step, func(t *testing.T) {
			f := newMaterializerFixture(t)
			log := testIssueLog("build/z", entity.IssueStatusOpen)
			opening := log.BuildID
			if step == "log/get" || step == "summary/update" {
				require.NoError(t, f.m.PersistLog(context.Background(), f.stores, log, opening))
			}
			if step == "summary/update" {
				log = testIssueLog("build/a", entity.IssueStatusClosed)
			}
			f.failures[step] = assert.AnError
			require.ErrorIs(t, f.m.PersistLog(context.Background(), f.stores, log, opening), assert.AnError)
		})
	}
}

func TestMaterializerRejectsInvalidTransitions(t *testing.T) {
	for _, scenario := range []string{"invalid status", "missing opening", "wrong opening", "invalid timestamp", "missing build"} {
		t.Run(scenario, func(t *testing.T) {
			f := newMaterializerFixture(t)
			log := testIssueLog("build/z", entity.IssueStatusOpen)
			opening := log.BuildID
			switch scenario {
			case "invalid status":
				log.Event = ""
			case "missing opening":
				opening = ""
			case "wrong opening":
				opening = "build/a"
			case "invalid timestamp":
				log.TimestampMs = 0
			case "missing build":
				log.BuildID, opening = "unknown", "unknown"
			}
			require.Error(t, f.m.PersistLog(context.Background(), f.stores, log, opening))
			require.Empty(t, f.summary)
		})
	}
}

func TestMaterializerRejectsConflictingSummary(t *testing.T) {
	for _, scenario := range []string{"build", "opening", "timestamp", "identity", "invalid summary", "exhausted version"} {
		t.Run(scenario, func(t *testing.T) {
			f := newMaterializerFixture(t)
			log := testIssueLog("build/z", entity.IssueStatusOpen)
			require.NoError(t, f.m.PersistLog(context.Background(), f.stores, log, log.BuildID))
			switch scenario {
			case "build":
				f.summary.BuildID = "different"
			case "opening":
				f.summary.FirstSeenBuildID = "different"
			case "timestamp":
				f.summary.ChangedAtMs++
			case "identity":
				f.summary.TaskID = "different"
			case "invalid summary":
				f.summary.Status = entity.IssueStatusUnknown
			case "exhausted version":
				f.summary.Version = math.MaxInt32
				log = testIssueLog("build/m", entity.IssueStatusOpen)
			}
			current := f.summary
			require.Error(t, f.m.PersistLog(context.Background(), f.stores, log, log.BuildID))
			require.Equal(t, current, f.summary)
		})
	}
}

func TestMaterializerHonorsCanceledContext(t *testing.T) {
	f := newMaterializerFixture(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	log := testIssueLog("build/z", entity.IssueStatusOpen)
	require.ErrorIs(t, f.m.PersistLog(ctx, f.stores, log, log.BuildID), context.Canceled)
	require.Empty(t, f.logs)
	require.Empty(t, f.summary)
}

func TestMaterializerRepairsOpenIssueOnRetry(t *testing.T) {
	for _, step := range []string{"open_issue/get", "open_issue/create", "open_issue/replace", "open_issue/delete"} {
		t.Run(step, func(t *testing.T) {
			f := newMaterializerFixture(t)
			log := testIssueLog("build/z", entity.IssueStatusOpen)
			opening := log.BuildID
			switch step {
			case "open_issue/replace":
				require.NoError(t, f.m.PersistLog(context.Background(), f.stores, log, opening))
				log = testIssueLog("build/a", entity.IssueStatusOpen)
				opening = log.BuildID
			case "open_issue/delete":
				require.NoError(t, f.m.PersistLog(context.Background(), f.stores, log, opening))
				log = testIssueLog("build/a", entity.IssueStatusClosed)
			}
			f.failures[step] = assert.AnError
			require.ErrorIs(t, f.m.PersistLog(context.Background(), f.stores, log, opening), assert.AnError)
			persisted := f.summary
			require.Equal(t, log.BuildID, persisted.BuildID)
			delete(f.failures, step)

			retry := log
			retry.TimestampMs = 9999
			require.NoError(t, f.m.PersistLog(context.Background(), f.stores, retry, opening))
			require.Equal(t, persisted, f.summary)
			if persisted.Status == entity.IssueStatusClosed {
				require.Empty(t, f.openIssue)
			} else {
				require.Equal(t, entity.OpenIssue{TaskID: log.TaskID, UnitID: log.UnitID, FirstSeenBuildID: opening}, f.openIssue)
			}
		})
	}
}

func TestOlderTransitionsRepairTheLatestOpening(t *testing.T) {
	for _, stale := range []entity.IssueStatus{entity.IssueStatusOpen, entity.IssueStatusClosed} {
		t.Run(string(stale), func(t *testing.T) {
			f := newMaterializerFixture(t)
			opened := testIssueLog("build/z", entity.IssueStatusOpen)
			closed := testIssueLog("build/a", entity.IssueStatusClosed)
			reopened := testIssueLog("build/m", entity.IssueStatusOpen)
			require.NoError(t, f.m.PersistLog(context.Background(), f.stores, opened, opened.BuildID))
			require.NoError(t, f.m.PersistLog(context.Background(), f.stores, closed, opened.BuildID))
			require.NoError(t, f.m.PersistLog(context.Background(), f.stores, reopened, reopened.BuildID))
			if stale == entity.IssueStatusOpen {
				f.openIssue = entity.OpenIssue{}
			} else {
				f.openIssue.FirstSeenBuildID = opened.BuildID
			}

			log := opened
			if stale == entity.IssueStatusClosed {
				log = closed
			}
			require.NoError(t, f.m.PersistLog(context.Background(), f.stores, log, opened.BuildID))
			require.Equal(t, reopened.BuildID, f.openIssue.FirstSeenBuildID)
			require.Equal(t, reopened.BuildID, f.summary.FirstSeenBuildID)
		})
	}
}

func TestDelayedOpenIssueCreateUsesTheLatestSummary(t *testing.T) {
	for _, status := range []entity.IssueStatus{entity.IssueStatusOpen, entity.IssueStatusClosed} {
		t.Run(string(status), func(t *testing.T) {
			f := newMaterializerFixture(t)
			opened := testIssueLog("build/z", entity.IssueStatusOpen)
			newer := testIssueLog("build/a", status)
			opening := opened.BuildID
			if status == entity.IssueStatusOpen {
				opening = newer.BuildID
			}
			f.beforeOpenIssueWrite = func() {
				require.NoError(t, f.m.PersistLog(context.Background(), f.stores, newer, opening))
			}

			require.NoError(t, f.m.PersistLog(context.Background(), f.stores, opened, opened.BuildID))
			if status == entity.IssueStatusClosed {
				require.Equal(t, entity.IssueStatusClosed, f.summary.Status)
				require.Empty(t, f.openIssue)
			} else {
				require.Equal(t, newer.BuildID, f.openIssue.FirstSeenBuildID)
			}
		})
	}
}

func TestDelayedOpenIssueWritesPreserveANewerOpening(t *testing.T) {
	for _, status := range []entity.IssueStatus{entity.IssueStatusOpen, entity.IssueStatusClosed} {
		t.Run(string(status), func(t *testing.T) {
			f := newMaterializerFixture(t)
			opened := testIssueLog("build/z", entity.IssueStatusOpen)
			incoming := testIssueLog("build/a", status)
			newer := testIssueLog("build/m", entity.IssueStatusOpen)
			require.NoError(t, f.m.PersistLog(context.Background(), f.stores, opened, opened.BuildID))
			f.beforeOpenIssueWrite = func() {
				require.NoError(t, f.m.PersistLog(context.Background(), f.stores, newer, newer.BuildID))
			}
			opening := opened.BuildID
			if status == entity.IssueStatusOpen {
				opening = incoming.BuildID
			}

			require.NoError(t, f.m.PersistLog(context.Background(), f.stores, incoming, opening))
			require.Equal(t, newer.BuildID, f.openIssue.FirstSeenBuildID)
			require.Equal(t, newer.BuildID, f.summary.FirstSeenBuildID)
		})
	}
}

func TestOpenIssueReadsTheSummaryAfterTheOpeningReference(t *testing.T) {
	f := newMaterializerFixture(t)
	opened := testIssueLog("build/z", entity.IssueStatusOpen)
	closed := testIssueLog("build/a", entity.IssueStatusClosed)
	newer := testIssueLog("build/m", entity.IssueStatusOpen)
	require.NoError(t, f.m.PersistLog(context.Background(), f.stores, opened, opened.BuildID))
	f.failures["open_issue/delete"] = assert.AnError
	require.ErrorIs(t, f.m.PersistLog(context.Background(), f.stores, closed, opened.BuildID), assert.AnError)
	delete(f.failures, "open_issue/delete")
	deletes := f.openIssueDeletes
	f.beforeOpenIssueGet = func() {
		require.NoError(t, f.m.PersistLog(context.Background(), f.stores, newer, newer.BuildID))
	}

	require.NoError(t, f.m.PersistLog(context.Background(), f.stores, closed, opened.BuildID))
	require.Equal(t, newer.BuildID, f.openIssue.FirstSeenBuildID)
	require.Equal(t, deletes, f.openIssueDeletes)
}

func TestOpenIssueRequiresAReadableSummary(t *testing.T) {
	f := newMaterializerFixture(t)
	err := materializeOpenIssue(context.Background(), f.stores, "validation", "unit")
	require.ErrorIs(t, err, storage.ErrNotFound)
	require.Empty(t, f.openIssue)
}

func TestOpenIssueRetryHonorsCanceledContext(t *testing.T) {
	f := newMaterializerFixture(t)
	log := testIssueLog("build/z", entity.IssueStatusOpen)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	f.beforeOpenIssueWrite = cancel

	require.ErrorIs(t, f.m.PersistLog(ctx, f.stores, log, log.BuildID), context.Canceled)
}

func TestReportedIssueDoesNotChangeLifecycle(t *testing.T) {
	f := newMaterializerFixture(t)
	opened := testIssueLog("build/z", entity.IssueStatusOpen)
	require.NoError(t, f.m.PersistLog(context.Background(), f.stores, opened, opened.BuildID))
	before, opening := f.summary, f.openIssue
	report := entity.IssueLog{TaskID: "validation", UnitID: "unit", BuildID: "build/a", Event: entity.IssueEventReported}
	require.NoError(t, f.m.PersistLog(context.Background(), f.stores, report, opened.BuildID))
	require.Equal(t, before, f.summary)
	require.Equal(t, opening, f.openIssue)
	retained := f.logs[logKey{"validation", "unit", "build/a", entity.IssueEventReported}]
	require.Equal(t, opened.BuildID, retained.FirstSeenBuildID)
	require.Positive(t, retained.TimestampMs)
	report.TimestampMs = retained.TimestampMs + 100
	require.NoError(t, f.m.PersistLog(context.Background(), f.stores, report, opened.BuildID))
	require.Equal(t, retained, f.logs[logKey{"validation", "unit", "build/a", entity.IssueEventReported}])
}

func TestReportedIssueCannotReopenClosedIssue(t *testing.T) {
	f := newMaterializerFixture(t)
	opened := testIssueLog("build/z", entity.IssueStatusOpen)
	closed := testIssueLog("build/m", entity.IssueStatusClosed)
	require.NoError(t, f.m.PersistLog(context.Background(), f.stores, opened, opened.BuildID))
	require.NoError(t, f.m.PersistLog(context.Background(), f.stores, closed, opened.BuildID))
	before := f.summary
	report := entity.IssueLog{TaskID: "validation", UnitID: "unit", BuildID: "build/a", Event: entity.IssueEventReported}
	require.NoError(t, f.m.PersistLog(context.Background(), f.stores, report, opened.BuildID))
	require.Equal(t, before, f.summary)
	require.Empty(t, f.openIssue)
}

func TestRequestSummaryRepairAndClosureWins(t *testing.T) {
	f := newMaterializerFixture(t)
	opened := testIssueLog("build/z", entity.IssueStatusOpen)
	require.NoError(t, f.m.PersistLog(context.Background(), f.stores, opened, opened.BuildID))
	require.Equal(t, entity.RequestIssueKindOpened, f.requestSummaries["9:validation:unit"].Kind)
	report := entity.IssueLog{TaskID: "validation", UnitID: "unit", Event: entity.IssueEventReported, BuildID: "build/a"}
	f.failures["request-summary/create"] = assert.AnError
	require.ErrorIs(t, f.m.PersistLog(context.Background(), f.stores, report, opened.BuildID), assert.AnError)
	retained := f.logs[logKey{"validation", "unit", "build/a", entity.IssueEventReported}]
	delete(f.failures, "request-summary/create")
	require.NoError(t, f.m.PersistLog(context.Background(), f.stores, report, opened.BuildID))
	require.Equal(t, entity.RequestIssueKindReported, f.requestSummaries["10:validation:unit"].Kind)
	require.Equal(t, retained, f.logs[logKey{"validation", "unit", "build/a", entity.IssueEventReported}])
	closed := testIssueLog("build/a", entity.IssueStatusClosed)
	f.failures["request-summary/update"] = assert.AnError
	require.ErrorIs(t, f.m.PersistLog(context.Background(), f.stores, closed, opened.BuildID), assert.AnError)
	delete(f.failures, "request-summary/update")
	require.NoError(t, f.m.PersistLog(context.Background(), f.stores, closed, opened.BuildID))
	require.Equal(t, entity.RequestIssueKindClosed, f.requestSummaries["10:validation:unit"].Kind)
	require.NoError(t, f.m.PersistLog(context.Background(), f.stores, report, opened.BuildID))
	require.Equal(t, entity.RequestIssueKindClosed, f.requestSummaries["10:validation:unit"].Kind)
	require.Equal(t, entity.IssueStatusClosed, f.summary.Status)
	require.Empty(t, f.openIssue)
}

func TestLegacyHistoryDoesNotInventRequestSummary(t *testing.T) {
	f := newMaterializerFixture(t)
	log := testIssueLog("build/z", entity.IssueStatusOpen)
	f.logs[logKey{log.TaskID, log.UnitID, log.BuildID, log.Event}] = log
	require.NoError(t, f.m.PersistLog(context.Background(), f.stores, log, log.BuildID))
	require.Equal(t, entity.IssueStatusOpen, f.summary.Status)
	require.Empty(t, f.requestSummaries)
	require.Empty(t, f.entries)
}

func TestIssueLogByAcceptanceEntriesRepairOnReplay(t *testing.T) {
	for _, step := range []string{"request-summary/create", "acceptance/get", "acceptance/create-nonempty-task", "acceptance/create-empty-task"} {
		t.Run(step, func(t *testing.T) {
			f := newMaterializerFixture(t)
			log := testIssueLog("build/z", entity.IssueStatusOpen)
			issue := entity.IssueLogByAcceptance{TaskID: log.TaskID, UnitID: log.UnitID, AcceptedAtMs: 100, RequestID: int64(9)}
			queue := entity.IssueLogByAcceptance{AcceptedAtMs: 100, RequestID: int64(9)}
			f.failures[step] = assert.AnError
			require.ErrorIs(t, f.m.PersistLog(context.Background(), f.stores, log, log.BuildID), assert.AnError)
			if step == "acceptance/create-empty-task" {
				require.Equal(t, map[entity.IssueLogByAcceptance]bool{issue: true}, f.entries)
			} else {
				require.Empty(t, f.entries)
			}
			delete(f.failures, step)
			// A later retry clock must not change either acceptance ordering or the retained event.
			log.TimestampMs += 9999
			for range 2 {
				require.NoError(t, f.m.PersistLog(context.Background(), f.stores, log, log.BuildID))
			}
			require.Equal(t, map[entity.IssueLogByAcceptance]bool{issue: true, queue: true}, f.entries)
		})
	}
}

func TestIssueLogByAcceptanceEntriesIncludeEveryEventKind(t *testing.T) {
	f := newMaterializerFixture(t)
	opened := testIssueLog("build/z", entity.IssueStatusOpen)
	reported := testIssueLog("build/a", entity.IssueStatusOpen)
	reported.Event = entity.IssueEventReported
	closed := testIssueLog("build/m", entity.IssueStatusClosed)
	for _, log := range []entity.IssueLog{opened, reported, closed} {
		require.NoError(t, f.m.PersistLog(context.Background(), f.stores, log, opened.BuildID))
	}
	require.Len(t, f.entries, 6)
	for id, request := range f.acceptedRequests {
		require.Contains(t, f.entries, entity.IssueLogByAcceptance{AcceptedAtMs: request.AcceptedAtMs, RequestID: id})
		require.Contains(t, f.entries, entity.IssueLogByAcceptance{
			TaskID: opened.TaskID, UnitID: opened.UnitID, AcceptedAtMs: request.AcceptedAtMs, RequestID: id})
	}
}

func TestIssueLogByAcceptanceEntriesShareQueueEntryAcrossIssues(t *testing.T) {
	f := newMaterializerFixture(t)
	// Reports do not require this fixture's single lifecycle-summary slot.
	for _, unit := range []string{"", "unit", "other"} {
		log := entity.IssueLog{TaskID: "validation", UnitID: unit, BuildID: "build/z", Event: entity.IssueEventReported}
		require.NoError(t, f.m.PersistLog(context.Background(), f.stores, log, "build/a"))
		require.Contains(t, f.entries, entity.IssueLogByAcceptance{
			TaskID: log.TaskID, UnitID: unit, AcceptedAtMs: 100, RequestID: int64(9)})
	}
	require.Len(t, f.entries, 4)
	require.Contains(t, f.entries, entity.IssueLogByAcceptance{AcceptedAtMs: 100, RequestID: int64(9)})
}

func TestIssueLogByAcceptanceEntriesRequireOriginalAcceptanceMetadata(t *testing.T) {
	for _, scenario := range []string{"missing request", "wrong identity", "unknown acceptance", "negative acceptance"} {
		t.Run(scenario, func(t *testing.T) {
			f := newMaterializerFixture(t)
			request := f.acceptedRequests[9]
			switch scenario {
			case "missing request":
				delete(f.acceptedRequests, 9)
			case "wrong identity":
				request.RequestID = int64(10)
			case "unknown acceptance":
				request.AcceptedAtMs = 0
			case "negative acceptance":
				request.AcceptedAtMs = -1
			}
			if scenario != "missing request" {
				f.acceptedRequests[9] = request
			}
			log := testIssueLog("build/z", entity.IssueStatusOpen)
			require.Error(t, f.m.PersistLog(context.Background(), f.stores, log, log.BuildID))
			require.Empty(t, f.entries)
			f.acceptedRequests[9] = entity.RequestSummary{RequestID: int64(9), AcceptedAtMs: 100}
			require.NoError(t, f.m.PersistLog(context.Background(), f.stores, log, log.BuildID))
			require.Len(t, f.entries, 2)
		})
	}
}

func TestMaterializerLifecycleMetrics(t *testing.T) {
	f := newMaterializerFixture(t)
	scope := tally.NewTestScope("", nil)
	f.m = NewMaterializer(scope)
	ctx := metrics.WithContextTags(context.Background(), metrics.NewTag("queue", "q"))

	opened := testIssueLog("build/z", entity.IssueStatusOpen)
	closed := testIssueLog("build/a", entity.IssueStatusClosed)
	closed.TimestampMs = opened.TimestampMs + (10 * time.Minute).Milliseconds()
	reopened := testIssueLog("build/m", entity.IssueStatusOpen)
	reopened.TimestampMs = closed.TimestampMs + (5 * time.Minute).Milliseconds()
	resolved := testIssueLog("build/m", entity.IssueStatusClosed)
	resolved.TimestampMs = reopened.TimestampMs + (2 * time.Hour).Milliseconds()
	reported := entity.IssueLog{TaskID: opened.TaskID, UnitID: opened.UnitID, BuildID: closed.BuildID,
		Event: entity.IssueEventReported, TimestampMs: opened.TimestampMs + (5 * time.Minute).Milliseconds()}

	for _, step := range []struct {
		log     entity.IssueLog
		opening string
	}{
		{opened, opened.BuildID},
		{reported, opened.BuildID},
		{closed, opened.BuildID},
		{reopened, reopened.BuildID},
		{resolved, reopened.BuildID},
		{opened, opened.BuildID},
		{closed, opened.BuildID},
		{reopened, reopened.BuildID},
	} {
		for range 2 {
			require.NoError(t, f.m.PersistLog(ctx, f.stores, step.log, step.opening))
		}
	}

	snapshot := scope.Snapshot()
	for name, want := range map[string]int64{"opened": 2, "closed": 2} {
		key := "issue_log_materializer.issue_lifecycle." + name + "+queue=q"
		require.Contains(t, snapshot.Counters(), key)
		assert.Equal(t, want, snapshot.Counters()[key].Value())
	}
	key := "issue_log_materializer.issue_lifecycle.time_to_resolution+queue=q"
	require.Contains(t, snapshot.Histograms(), key)
	counts := snapshot.Histograms()[key].Durations()
	assert.EqualValues(t, 1, counts[10*time.Minute])
	assert.EqualValues(t, 1, counts[2*time.Hour])
	var samples int64
	for _, count := range counts {
		samples += count
	}
	assert.EqualValues(t, 2, samples)
}

func TestLifecycleMetricsProjectionRetry(t *testing.T) {
	for _, failedWrite := range []string{"summary/create", "open_issue/create", "request-summary/create"} {
		t.Run(failedWrite, func(t *testing.T) {
			f := newMaterializerFixture(t)
			scope := tally.NewTestScope("", nil)
			f.m = NewMaterializer(scope)
			opened := testIssueLog("build/z", entity.IssueStatusOpen)
			key := "issue_log_materializer.issue_lifecycle.opened+"

			f.failures[failedWrite] = assert.AnError
			require.ErrorIs(t, f.m.PersistLog(context.Background(), f.stores, opened, opened.BuildID), assert.AnError)
			if failedWrite == "summary/create" {
				assert.NotContains(t, scope.Snapshot().Counters(), key)
			} else {
				require.Contains(t, scope.Snapshot().Counters(), key)
				assert.EqualValues(t, 1, scope.Snapshot().Counters()[key].Value())
			}

			delete(f.failures, failedWrite)
			for range 2 {
				require.NoError(t, f.m.PersistLog(context.Background(), f.stores, opened, opened.BuildID))
			}
			require.Contains(t, scope.Snapshot().Counters(), key)
			assert.EqualValues(t, 1, scope.Snapshot().Counters()[key].Value())
		})
	}
}

func TestLifecycleMetricsConditionalWriteConflict(t *testing.T) {
	for _, write := range []string{"create", "update"} {
		t.Run(write, func(t *testing.T) {
			f := newMaterializerFixture(t)
			scope := tally.NewTestScope("", nil)
			f.m = NewMaterializer(scope)
			opened := testIssueLog("build/z", entity.IssueStatusOpen)
			incoming := opened
			counter := "opened"
			if write == "update" {
				require.NoError(t, f.m.PersistLog(context.Background(), f.stores, opened, opened.BuildID))
				incoming = testIssueLog("build/a", entity.IssueStatusClosed)
				counter = "closed"
			}
			winner := func() {
				require.NoError(t, f.m.PersistLog(context.Background(), f.stores, incoming, opened.BuildID))
			}
			if write == "create" {
				f.beforeCreate = winner
			} else {
				f.beforeUpdate = winner
			}

			require.NoError(t, f.m.PersistLog(context.Background(), f.stores, incoming, opened.BuildID))
			key := "issue_log_materializer.issue_lifecycle." + counter + "+"
			require.Contains(t, scope.Snapshot().Counters(), key)
			assert.EqualValues(t, 1, scope.Snapshot().Counters()[key].Value())
			if write == "update" {
				key := "issue_log_materializer.issue_lifecycle.time_to_resolution+"
				require.Contains(t, scope.Snapshot().Histograms(), key)
				assert.EqualValues(t, 1, scope.Snapshot().Histograms()[key].Durations()[time.Minute])
			}
		})
	}
}

func TestLifecycleResolutionDuration(t *testing.T) {
	for _, test := range []struct {
		name        string
		missingOpen bool
		opening     string
		elapsed     time.Duration
		wantSample  bool
		wantBucket  time.Duration
	}{
		{name: "missing opening", missingOpen: true},
		{name: "different opening", opening: "build/a"},
		{name: "clock skew", elapsed: -time.Millisecond, wantSample: true, wantBucket: time.Minute},
		{name: "long-lived issue", elapsed: 45 * 24 * time.Hour, wantSample: true, wantBucket: time.Duration(math.MaxInt64)},
	} {
		t.Run(test.name, func(t *testing.T) {
			f := newMaterializerFixture(t)
			scope := tally.NewTestScope("", nil)
			f.m = NewMaterializer(scope)
			opened := testIssueLog("build/z", entity.IssueStatusOpen)
			if !test.missingOpen {
				require.NoError(t, f.m.PersistLog(context.Background(), f.stores, opened, opened.BuildID))
			}
			closed := testIssueLog("build/a", entity.IssueStatusClosed)
			closed.TimestampMs = opened.TimestampMs + test.elapsed.Milliseconds()
			opening := opened.BuildID
			if test.opening != "" {
				opening = test.opening
			}

			require.NoError(t, f.m.PersistLog(context.Background(), f.stores, closed, opening))
			snapshot := scope.Snapshot()
			counterKey := "issue_log_materializer.issue_lifecycle.closed+"
			require.Contains(t, snapshot.Counters(), counterKey)
			assert.EqualValues(t, 1, snapshot.Counters()[counterKey].Value())
			key := "issue_log_materializer.issue_lifecycle.time_to_resolution+"
			if !test.wantSample {
				assert.NotContains(t, snapshot.Histograms(), key)
				return
			}
			require.Contains(t, snapshot.Histograms(), key)
			assert.EqualValues(t, 1, snapshot.Histograms()[key].Durations()[test.wantBucket])
		})
	}
}

func TestLifecycleMetricsIgnoreRepeatedClosure(t *testing.T) {
	f := newMaterializerFixture(t)
	scope := tally.NewTestScope("", nil)
	f.m = NewMaterializer(scope)
	opened := testIssueLog("build/z", entity.IssueStatusOpen)
	require.NoError(t, f.m.PersistLog(context.Background(), f.stores, opened, opened.BuildID))
	for _, build := range []string{"build/a", "build/m"} {
		closed := testIssueLog(build, entity.IssueStatusClosed)
		require.NoError(t, f.m.PersistLog(context.Background(), f.stores, closed, opened.BuildID))
	}

	require.Equal(t, "build/m", f.summary.BuildID)
	snapshot := scope.Snapshot()
	counter := "issue_log_materializer.issue_lifecycle.closed+"
	require.Contains(t, snapshot.Counters(), counter)
	assert.EqualValues(t, 1, snapshot.Counters()[counter].Value())
	histogram := "issue_log_materializer.issue_lifecycle.time_to_resolution+"
	require.Contains(t, snapshot.Histograms(), histogram)
	assert.EqualValues(t, 1, snapshot.Histograms()[histogram].Durations()[time.Minute])
}
