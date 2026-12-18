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

package issuetrack

import (
	"context"
	"sort"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/uber-go/tally"
	basehook "github.com/uber/submitqueue/api/base/hook"
	entityqueue "github.com/uber/submitqueue/platform/base/messagequeue"
	"github.com/uber/submitqueue/platform/consumer"
	queuemock "github.com/uber/submitqueue/platform/extension/messagequeue/mock"
	"github.com/uber/submitqueue/stovepipe/core/messagequeue"
	"github.com/uber/submitqueue/stovepipe/core/queueconfig"
	"github.com/uber/submitqueue/stovepipe/core/requestlog"
	"github.com/uber/submitqueue/stovepipe/entity"
	queueconfigmock "github.com/uber/submitqueue/stovepipe/extension/queueconfig/mock"
	"github.com/uber/submitqueue/stovepipe/extension/storage"
	storagemock "github.com/uber/submitqueue/stovepipe/extension/storage/mock"
	"go.uber.org/mock/gomock"
	"go.uber.org/zap"
)

const testQueue = "validation/main"

const (
	_analysisWaitMs  int64 = 151
	_recoveryDelayMs int64 = 157
)

type logKey struct {
	issueKey
	build string
	event entity.IssueEvent
}

type fixture struct {
	entries        map[entity.IssueLogByAcceptance]bool
	requestHistory map[string]entity.RequestLog
	requestIssues  map[int64]map[issueKey]entity.RequestIssueSummary
	materializer   requestlog.Materializer
	failOnPhase    entity.IssueTrackingPhase
	t              *testing.T
	mocks          *gomock.Controller
	controller     *Controller
	factory        *storagemock.MockFactory
	store          storage.Storage
	states         map[issueKey]entity.IssueState
	summaries      map[issueKey]entity.IssueSummary
	openIssues     map[issueKey]entity.OpenIssue
	logs           map[logKey]entity.IssueLog
	progress       entity.IssueTrackingState
	hasProgress    bool
	failures       map[string]int
	initialLogs    map[logKey]entity.IssueLog
	builds         map[string]entity.Build
	requests       map[int64]entity.Request
	buildIssues    map[string]map[issueKey]entity.BuildIssue

	hookMessages  []entityqueue.Message
	fixMessages   []entityqueue.Message
	onFixPublish  func(entityqueue.Message)
	onHistoryRead func()
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	f := &fixture{t: t, mocks: gomock.NewController(t), states: map[issueKey]entity.IssueState{}, logs: map[logKey]entity.IssueLog{}, failures: map[string]int{}, initialLogs: map[logKey]entity.IssueLog{}}
	f.factory = storagemock.NewMockFactory(f.mocks)
	f.requestIssues = map[int64]map[issueKey]entity.RequestIssueSummary{}
	f.builds = map[string]entity.Build{}
	f.requests = map[int64]entity.Request{}
	f.buildIssues = map[string]map[issueKey]entity.BuildIssue{}
	f.summaries = map[issueKey]entity.IssueSummary{}
	f.openIssues = map[issueKey]entity.OpenIssue{}
	f.source("older", 1, entity.BuildStatusSucceeded)
	store := storagemock.NewMockStorage(f.mocks)
	f.store = store
	f.entries = make(map[entity.IssueLogByAcceptance]bool)
	requestSummaries := storagemock.NewMockRequestSummaryStore(f.mocks)
	store.EXPECT().GetRequestSummaryStore().Return(requestSummaries).AnyTimes()
	requestSummaries.EXPECT().Get(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, id int64) (entity.RequestSummary, error) {
		if _, ok := f.requests[id]; !ok {
			return entity.RequestSummary{}, storage.ErrNotFound
		}
		return entity.RequestSummary{RequestID: id, Queue: testQueue, AcceptedAtMs: 100}, nil
	}).AnyTimes()
	entriesStore := storagemock.NewMockIssueLogByAcceptanceStore(f.mocks)
	store.EXPECT().GetIssueLogByAcceptanceStore().Return(entriesStore).AnyTimes()
	entriesStore.EXPECT().Create(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, entry entity.IssueLogByAcceptance) error {
		step := "acceptance/create-nonempty-task"
		if entry.TaskID == "" {
			step = "acceptance/create-empty-task"
		}
		if err := f.fail(step); err != nil {
			return err
		}
		if f.entries[entry] {
			return storage.ErrAlreadyExists
		}
		f.entries[entry] = true
		return nil
	}).AnyTimes()
	states := storagemock.NewMockIssueStateStore(f.mocks)
	history := storagemock.NewMockIssueLogStore(f.mocks)
	summaries := storagemock.NewMockIssueSummaryStore(f.mocks)
	openIssues := storagemock.NewMockOpenIssueStore(f.mocks)
	requestIssues := storagemock.NewMockRequestIssueSummaryStore(f.mocks)
	store.EXPECT().GetRequestIssueSummaryStore().Return(requestIssues).AnyTimes()
	requestIssues.EXPECT().Create(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, issue entity.RequestIssueSummary) error {
		if err := f.fail("request-issue/create"); err != nil {
			return err
		}
		if f.requestIssues[issue.RequestID] == nil {
			f.requestIssues[issue.RequestID] = map[issueKey]entity.RequestIssueSummary{}
		}
		key := issueKey{issue.TaskID, issue.UnitID}
		if _, ok := f.requestIssues[issue.RequestID][key]; ok {
			return storage.ErrAlreadyExists
		}
		f.requestIssues[issue.RequestID][key] = issue
		return nil
	}).AnyTimes()
	requestIssues.EXPECT().Get(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, request int64, task, unit string) (entity.RequestIssueSummary, error) {
		if err := f.fail("request-issue/get"); err != nil {
			return entity.RequestIssueSummary{}, err
		}
		issue, ok := f.requestIssues[request][issueKey{task, unit}]
		if !ok {
			return entity.RequestIssueSummary{}, storage.ErrNotFound
		}
		return issue, nil
	}).AnyTimes()
	requestIssues.EXPECT().Update(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, issue entity.RequestIssueSummary, oldVersion, newVersion int32) error {
		if err := f.fail("request-issue/update"); err != nil {
			return err
		}
		key := issueKey{issue.TaskID, issue.UnitID}
		current, ok := f.requestIssues[issue.RequestID][key]
		if !ok || current.Version != oldVersion {
			return storage.ErrVersionMismatch
		}
		issue.Version = newVersion
		f.requestIssues[issue.RequestID][key] = issue
		return nil
	}).AnyTimes()
	tracking := storagemock.NewMockIssueTrackingStore(f.mocks)
	f.factory.EXPECT().For(storage.Config{QueueName: testQueue}).Return(store, nil).AnyTimes()
	store.EXPECT().GetIssueStateStore().Return(states).AnyTimes()
	store.EXPECT().GetIssueLogStore().Return(history).AnyTimes()
	store.EXPECT().GetIssueSummaryStore().Return(summaries).AnyTimes()
	store.EXPECT().GetOpenIssueStore().Return(openIssues).AnyTimes()
	store.EXPECT().GetIssueTrackingStore().Return(tracking).AnyTimes()

	states.EXPECT().Get(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, task, unit string) (entity.IssueState, error) {
		if err := f.fail("issue/get"); err != nil {
			return entity.IssueState{}, err
		}
		issue, ok := f.states[issueKey{task, unit}]
		if !ok {
			return entity.IssueState{}, storage.ErrNotFound
		}
		return issue, nil
	}).AnyTimes()
	states.EXPECT().Create(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, issue entity.IssueState) error {
		if err := f.fail("issue/create"); err != nil {
			return err
		}
		key := issueKey{issue.TaskID, issue.UnitID}
		if _, ok := f.states[key]; ok {
			return storage.ErrAlreadyExists
		}
		f.states[key] = issue
		return nil
	}).AnyTimes()
	states.EXPECT().Update(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, issue entity.IssueState, oldVersion, newVersion int32) error {
		if err := f.fail("issue/update"); err != nil {
			return err
		}
		key := issueKey{issue.TaskID, issue.UnitID}
		current, ok := f.states[key]
		if !ok || current.Version != oldVersion {
			return storage.ErrVersionMismatch
		}
		issue.Version = newVersion
		f.states[key] = issue
		return nil
	}).AnyTimes()
	history.EXPECT().Create(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, log entity.IssueLog) error {
		if err := f.fail("history/create"); err != nil {
			return err
		}
		key := logKey{issueKey{log.TaskID, log.UnitID}, log.BuildID, log.Event}
		if _, ok := f.initialLogs[key]; ok {
			return storage.ErrAlreadyExists
		}
		if _, ok := f.logs[key]; ok {
			return storage.ErrAlreadyExists
		}
		f.logs[key] = log
		return nil
	}).AnyTimes()
	history.EXPECT().Get(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, task, unit, build string, event entity.IssueEvent) (entity.IssueLog, error) {
		if err := f.fail("history/get"); err != nil {
			return entity.IssueLog{}, err
		}
		key := logKey{issueKey{task, unit}, build, event}
		if log, ok := f.logs[key]; ok {
			return log, nil
		}
		if log, ok := f.initialLogs[key]; ok {
			return log, nil
		}
		return entity.IssueLog{}, storage.ErrNotFound
	}).AnyTimes()
	summaries.EXPECT().Get(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, task, unit string) (entity.IssueSummary, error) {
		if err := f.fail("summary/get"); err != nil {
			return entity.IssueSummary{}, err
		}
		summary, ok := f.summaries[issueKey{task, unit}]
		if !ok {
			return entity.IssueSummary{}, storage.ErrNotFound
		}
		return summary, nil
	}).AnyTimes()
	summaries.EXPECT().Create(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, summary entity.IssueSummary) error {
		if err := f.fail("summary/create"); err != nil {
			return err
		}
		key := issueKey{summary.TaskID, summary.UnitID}
		if _, ok := f.summaries[key]; ok {
			return storage.ErrAlreadyExists
		}
		f.summaries[key] = summary
		return nil
	}).AnyTimes()
	summaries.EXPECT().Update(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, summary entity.IssueSummary, oldVersion, newVersion int32) error {
		if err := f.fail("summary/update"); err != nil {
			return err
		}
		key := issueKey{summary.TaskID, summary.UnitID}
		current, ok := f.summaries[key]
		if !ok || current.Version != oldVersion {
			return storage.ErrVersionMismatch
		}
		summary.Version = newVersion
		f.summaries[key] = summary
		return nil
	}).AnyTimes()
	openIssues.EXPECT().Get(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, task, unit string) (entity.OpenIssue, error) {
		if err := f.fail("open-issue/get"); err != nil {
			return entity.OpenIssue{}, err
		}
		issue, ok := f.openIssues[issueKey{task, unit}]
		if !ok {
			return entity.OpenIssue{}, storage.ErrNotFound
		}
		return issue, nil
	}).AnyTimes()
	openIssues.EXPECT().Create(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, issue entity.OpenIssue) error {
		if err := f.fail("open-issue/create"); err != nil {
			return err
		}
		key := issueKey{issue.TaskID, issue.UnitID}
		if _, ok := f.openIssues[key]; ok {
			return storage.ErrAlreadyExists
		}
		f.openIssues[key] = issue
		return nil
	}).AnyTimes()
	openIssues.EXPECT().Replace(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, issue entity.OpenIssue, expected string) (bool, error) {
		if err := f.fail("open-issue/replace"); err != nil {
			return false, err
		}
		key := issueKey{issue.TaskID, issue.UnitID}
		if current, ok := f.openIssues[key]; !ok || current.FirstSeenBuildID != expected {
			return false, nil
		}
		f.openIssues[key] = issue
		return true, nil
	}).AnyTimes()
	openIssues.EXPECT().Delete(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, issue entity.OpenIssue) (bool, error) {
		if err := f.fail("open-issue/delete"); err != nil {
			return false, err
		}
		key := issueKey{issue.TaskID, issue.UnitID}
		if current, ok := f.openIssues[key]; !ok || current.FirstSeenBuildID != issue.FirstSeenBuildID {
			return false, nil
		}
		delete(f.openIssues, key)
		return true, nil
	}).AnyTimes()
	tracking.EXPECT().Get(gomock.Any()).DoAndReturn(func(context.Context) (entity.IssueTrackingState, error) {
		if err := f.fail("progress/get"); err != nil {
			return entity.IssueTrackingState{}, err
		}
		if !f.hasProgress {
			return entity.IssueTrackingState{}, storage.ErrNotFound
		}
		return f.progress, nil
	}).AnyTimes()
	tracking.EXPECT().Create(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, state entity.IssueTrackingState) error {
		if err := f.fail("progress/create"); err != nil {
			return err
		}
		if f.hasProgress {
			return storage.ErrAlreadyExists
		}
		f.progress = state
		f.hasProgress = true
		return nil
	}).AnyTimes()
	tracking.EXPECT().Update(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, state entity.IssueTrackingState, oldVersion, newVersion int32) error {
		if err := f.fail("progress/update"); err != nil {
			return err
		}
		if f.failOnPhase != "" && state.Phase == f.failOnPhase {
			f.failOnPhase = ""
			return assert.AnError
		}
		if !f.hasProgress || f.progress.Version != oldVersion {
			return storage.ErrVersionMismatch
		}
		state.Version = newVersion
		f.progress = state
		return nil
	}).AnyTimes()

	builds := storagemock.NewMockBuildStore(f.mocks)
	requests := storagemock.NewMockRequestStore(f.mocks)
	buildIssues := storagemock.NewMockBuildIssueStore(f.mocks)
	store.EXPECT().GetBuildStore().Return(builds).AnyTimes()
	store.EXPECT().GetRequestStore().Return(requests).AnyTimes()
	store.EXPECT().GetBuildIssueStore().Return(buildIssues).AnyTimes()
	builds.EXPECT().Get(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, id string) (entity.Build, error) {
		if err := f.fail("build/get"); err != nil {
			return entity.Build{}, err
		}
		value, ok := f.builds[id]
		if !ok {
			return entity.Build{}, storage.ErrNotFound
		}
		return value, nil
	}).AnyTimes()
	requests.EXPECT().Get(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, id int64) (entity.Request, error) {
		if err := f.fail("request/get"); err != nil {
			return entity.Request{}, err
		}
		value, ok := f.requests[id]
		if !ok {
			return entity.Request{}, storage.ErrNotFound
		}
		return value, nil
	}).AnyTimes()
	buildIssues.EXPECT().Get(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, build, task, unit string) (entity.BuildIssue, error) {
		if err := f.fail("build-issues/get"); err != nil {
			return entity.BuildIssue{}, err
		}
		value, ok := f.buildIssues[build][issueKey{task, unit}]
		if !ok {
			return entity.BuildIssue{}, storage.ErrNotFound
		}
		return value, nil
	}).AnyTimes()
	buildIssues.EXPECT().List(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, build string, bounds storage.BuildIssueRange) ([]entity.BuildIssue, error) {
		if err := f.fail("build-issues/list"); err != nil {
			return nil, err
		}
		keys := make([]issueKey, 0)
		for key := range f.buildIssues[build] {
			if key.task > bounds.After.TaskID || (key.task == bounds.After.TaskID && key.unit > bounds.After.UnitID) {
				keys = append(keys, key)
			}
		}
		sortKeys(keys)
		if len(keys) > bounds.Limit {
			keys = keys[:bounds.Limit]
		}
		result := make([]entity.BuildIssue, 0, len(keys))
		for _, key := range keys {
			result = append(result, f.buildIssues[build][key])
		}
		return result, nil
	}).AnyTimes()
	states.EXPECT().List(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, bounds storage.IssueStateRange) ([]entity.IssueState, error) {
		if err := f.fail("issue/list"); err != nil {
			return nil, err
		}
		keys := make([]issueKey, 0)
		for key := range f.states {
			if key.task > bounds.After.TaskID || (key.task == bounds.After.TaskID && key.unit > bounds.After.UnitID) {
				keys = append(keys, key)
			}
		}
		sortKeys(keys)
		if len(keys) > bounds.Limit {
			keys = keys[:bounds.Limit]
		}
		result := make([]entity.IssueState, 0, len(keys))
		for _, key := range keys {
			result = append(result, f.states[key])
		}
		return result, nil
	}).AnyTimes()
	queue := queuemock.NewMockQueue(f.mocks)
	publisher := queuemock.NewMockPublisher(f.mocks)
	queue.EXPECT().Publisher().Return(publisher).AnyTimes()
	publisher.EXPECT().Publish(gomock.Any(), "fix", gomock.Any()).DoAndReturn(func(_ context.Context, _ string, msg entityqueue.Message) error {
		f.fixMessages = append(f.fixMessages, msg)
		if f.onFixPublish != nil {
			f.onFixPublish(msg)
		}
		return f.fail("fix/publish")
	}).AnyTimes()
	publisher.EXPECT().Publish(gomock.Any(), "hook", gomock.Any()).DoAndReturn(func(_ context.Context, _ string, msg entityqueue.Message) error {
		f.hookMessages = append(f.hookMessages, msg)
		return f.fail("hook/publish")
	}).AnyTimes()
	registry, err := consumer.NewTopicRegistry([]consumer.TopicConfig{
		{Key: messagequeue.TopicKeyFix, Name: "fix", Queue: queue},
		{Key: basehook.TopicKeyHook, Name: "hook", Queue: queue},
	})
	require.NoError(t, err)
	f.requestHistory = map[string]entity.RequestLog{}
	f.materializer = requestlog.NewMaterializer(tally.NoopScope)
	requestHistory := storagemock.NewMockRequestLogStore(f.mocks)
	store.EXPECT().GetRequestLogStore().Return(requestHistory).AnyTimes()
	requestHistory.EXPECT().Create(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, log entity.RequestLog) error {
		if err := f.fail("request-history/create"); err != nil {
			return err
		}
		key := entity.FormatRequestID(log.RequestID) + ":" + log.ID
		if _, exists := f.requestHistory[key]; exists {
			return storage.ErrAlreadyExists
		}
		f.requestHistory[key] = log
		return nil
	}).AnyTimes()
	requestHistory.EXPECT().Get(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, requestID int64, logID string) (entity.RequestLog, error) {
		if err := f.fail("request-history/get"); err != nil {
			return entity.RequestLog{}, err
		}
		if f.onHistoryRead != nil {
			f.onHistoryRead()
		}
		log, exists := f.requestHistory[entity.FormatRequestID(requestID)+":"+logID]
		if !exists {
			return entity.RequestLog{}, storage.ErrNotFound
		}
		return log, nil
	}).AnyTimes()

	configs := queueconfigmock.NewMockStore(f.mocks)

	cfg := queueconfig.QueueConfig{Name: testQueue}
	cfg.Stages.IssueTrack.RecheckDelayMs = _analysisWaitMs
	cfg.Stages.IssueTrack.RecoveryWaitDelayMs = _recoveryDelayMs

	configs.EXPECT().Get(gomock.Any(), testQueue).Return(cfg, nil).AnyTimes()

	f.controller = NewController(
		zap.NewNop().Sugar(),
		tally.NoopScope,
		f.factory,
		configs,
		f.materializer,
		registry,
		messagequeue.TopicKeyIssueTrack,
		"test",
	)
	f.controller.nowMs = func() int64 { return 1000 }
	return f
}

func (f *fixture) fail(name string) error {
	if f.failures[name] > 0 {
		f.failures[name]--
		return assert.AnError
	}
	return nil
}

func currentCursor() entity.IssueTrackingState {
	return entity.IssueTrackingState{RequestID: int64(100), BuildID: "build/100", NotificationID: "100/issues", CursorTaskID: "task", CursorUnitID: "unit", Phase: entity.IssueTrackingPhaseRefreshing, Version: 1}
}

func (f *fixture) retain(progress entity.IssueTrackingState) {
	f.t.Helper()
	require.NoError(f.t, progress.Validate())
	f.progress, f.hasProgress = progress, true
}

func sortKeys(keys []issueKey) {
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].task != keys[j].task {
			return keys[i].task < keys[j].task
		}
		return keys[i].unit < keys[j].unit
	})
}

func (f *fixture) source(buildID string, requestID int64, status entity.BuildStatus) {
	f.builds[buildID] = entity.Build{ID: buildID, RequestID: requestID, Status: status, Version: 1}
	request := entity.Request{ID: requestID, Queue: testQueue, BuildID: buildID, State: entity.RequestStateProcessing, Version: 1}
	if status.IsTerminal() {
		request.TerminalBuildID = buildID
		request.State = entity.RequestStateFailed
	}
	f.requests[requestID] = request
}

func (f *fixture) reportIssue(build, task, unit string) {
	if f.buildIssues[build] == nil {
		f.buildIssues[build] = map[issueKey]entity.BuildIssue{}
	}
	f.buildIssues[build][issueKey{task, unit}] = entity.BuildIssue{TaskID: task, UnitID: unit}
}

func (f *fixture) seedIssue(task, unit string, status entity.IssueStatus) {
	f.states[issueKey{task, unit}] = entity.IssueState{TaskID: task, UnitID: unit, Status: status, FirstSeenBuildID: "older", Version: 7, LastProcessedBuildID: "older", LastChangedBuildID: "older", ChangedAtMs: 500}
	f.initialLogs[logKey{issueKey{task, unit}, "older", entity.IssueEvent(status)}] = entity.IssueLog{TaskID: task, UnitID: unit, BuildID: "older", Event: entity.IssueEvent(status), TimestampMs: 500}
	f.summaries[issueKey{task, unit}] = entity.IssueSummary{TaskID: task, UnitID: unit, Status: status,
		FirstSeenBuildID: "older", RequestID: int64(1), BuildID: "older", ChangedAtMs: 500, Version: 1}
	if status == entity.IssueStatusOpen {
		f.openIssues[issueKey{task, unit}] = entity.OpenIssue{TaskID: task, UnitID: unit, FirstSeenBuildID: "older"}
	}
}

func TestProcessReturnsConfigurationError(t *testing.T) {
	f := newFixture(t)

	configs := queueconfigmock.NewMockStore(f.mocks)

	configs.EXPECT().Get(gomock.Any(), testQueue).Return(queueconfig.QueueConfig{}, assert.AnError)

	f.controller.queueConfigs = configs

	require.ErrorIs(t, f.deliver(f.message("older", false), false), assert.AnError)
}
