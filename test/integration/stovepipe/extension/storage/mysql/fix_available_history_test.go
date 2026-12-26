// Copyright (c) 2025 Uber Technologies, Inc.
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

package mysql

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/uber-go/tally"
	entityqueue "github.com/uber/submitqueue/platform/base/messagequeue"
	consumermock "github.com/uber/submitqueue/platform/consumer/mock"
	"github.com/uber/submitqueue/platform/errs"
	"github.com/uber/submitqueue/stovepipe/controller/fixtrack"
	"github.com/uber/submitqueue/stovepipe/core/fixhistory"
	mq "github.com/uber/submitqueue/stovepipe/core/messagequeue"
	"github.com/uber/submitqueue/stovepipe/core/requestlog"
	logmock "github.com/uber/submitqueue/stovepipe/core/requestlog/mock"
	"github.com/uber/submitqueue/stovepipe/entity"
	"github.com/uber/submitqueue/stovepipe/extension/fixer"
	fixermock "github.com/uber/submitqueue/stovepipe/extension/fixer/mock"
	"github.com/uber/submitqueue/stovepipe/extension/storage"
	"go.uber.org/mock/gomock"
)

func testFixAvailableHistory(t *testing.T, factory storage.Factory) {
	const backendID = "repair"
	const fixID = "run/42"
	const url = "https://example.org/pull/13"
	const secondURL = "https://example.org/pull/14"
	for _, tt := range []struct {
		name           string
		callbackFirst  bool
		dryRun         bool
		enqueueFailure bool
		pending        bool
	}{
		{name: "acceptance first with interrupted history write"},
		{name: "callback first", callbackFirst: true, pending: true},
		{name: "dry run", dryRun: true},
		{name: "dispatch enqueue fails after receipt is durable", enqueueFailure: true},
		{name: "dispatch enqueue failure does not stop polling", enqueueFailure: true, pending: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx := t.Context()
			queue := strings.ReplaceAll(tt.name, " ", "-")
			scoped, err := factory.For(storage.Config{QueueName: queue})
			require.NoError(t, err)
			store := scoped.GetFixReportStore()
			logs := requestlog.NewMaterializer(tally.NoopScope)
			register := func(requestID, taskID string) {
				t.Helper()
				request := entity.Request{Queue: queue, ID: requestID}
				log := requestlog.NewRequestEventLog(request, entity.RequestEventFixSubmitted, taskID, map[string]string{requestlog.MetadataKeyExecutorID: backendID, requestlog.MetadataKeyFixID: fixID, requestlog.MetadataKeyTaskID: taskID})
				require.NoError(t, logs.PersistLog(ctx, scoped, log))
				require.NoError(t, fixhistory.AssociateAcceptedFix(ctx, scoped, logs, request, backendID, fixID))
			}
			if !tt.callbackFirst {
				register("1", "task-A")
				_, err = store.Get(ctx, backendID, fixID, "")
				require.ErrorIs(t, err, storage.ErrNotFound)
				events, err := scoped.GetRequestLogStore().List(ctx, "1")
				require.NoError(t, err)
				require.Len(t, events, 1)
				require.Equal(t, entity.RequestEventFixSubmitted, events[0].Event)
			}
			result := entity.FixReport{Queue: queue, ExecutorID: backendID, FixID: fixID, Payload: []byte(`{}`)}
			require.NoError(t, store.Create(ctx, result))
			m := gomock.NewController(t)
			executors := fixermock.NewMockFactory(m)
			obs := fixermock.NewMockReportTracker(m)
			executor := struct {
				fixer.RepairExecutor
				fixer.ReportTracker
			}{fixermock.NewMockRepairExecutor(m), obs}
			executors.EXPECT().For(fixer.Config{QueueName: queue}).Return([]fixer.Registration{{ID: backendID, Executor: executor}}, nil)
			observation := entity.FixObservation{State: entity.FixStatePending, ChangeURLs: []string{url, secondURL, url}, ExistingChangeURLs: []string{secondURL}}
			if !tt.pending {
				observation.State = entity.FixStateSucceeded
			}
			if tt.dryRun {
				observation = entity.FixObservation{State: entity.FixStateSkipped, Reason: "dry_run"}
			}
			obs.EXPECT().ObserveFix(gomock.Any(), result).Return(observation, nil)
			var projector requestlog.Materializer = logs
			interrupted := errors.New("history write interrupted after CAS")
			enqueueErr := errs.NewRetryableError(fmt.Errorf("notification unavailable: %w", requestlog.ErrHookPublish))
			var failEnqueue bool
			var dispatchAttempts int
			if tt.enqueueFailure {
				failEnqueue = true
				mock := logmock.NewMockMaterializer(m)
				mock.EXPECT().PersistLog(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, stores storage.Storage, log entity.RequestLog) error {
					if err := logs.PersistLog(ctx, stores, log); err != nil {
						return err
					}
					if log.Event == entity.RequestEventFixDispatched {
						dispatchAttempts++
						if failEnqueue {
							return enqueueErr
						}
					}
					return nil
				}).AnyTimes()
				projector = mock
			} else if !tt.callbackFirst && !tt.dryRun {
				mock := logmock.NewMockMaterializer(m)
				mock.EXPECT().PersistLog(gomock.Any(), gomock.Any(), gomock.Cond(func(log entity.RequestLog) bool {
					return log.Event == entity.RequestEventFixAvailable
				})).Return(interrupted)
				mock.EXPECT().PersistLog(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(logs.PersistLog).AnyTimes()
				projector = mock
			}
			worker := fixtrack.NewController(factory, executors, projector, pollingFixConfig(t, queue), "worker")
			delivery := consumermock.NewMockDelivery(m)
			payload, err := mq.Marshal(&mq.FixTrack{QueueName: queue, ExecutorId: backendID, FixId: fixID})
			require.NoError(t, err)
			delivery.EXPECT().Message().Return(entityqueue.Message{Tenant: queue, Payload: payload}).AnyTimes()
			if tt.enqueueFailure && tt.pending {
				delivery.EXPECT().Hold(gomock.Any()).Times(1)
			}
			if !tt.dryRun {
				delivery.EXPECT().Hold(gomock.Any()).AnyTimes()
			}
			if tt.enqueueFailure {
				if tt.pending {
					require.NoError(t, worker.Process(ctx, delivery))
				} else {
					err := worker.Process(ctx, delivery)
					require.ErrorIs(t, err, enqueueErr)
					require.True(t, errs.IsRetryable(errs.NewClassifierProcessor().Process(err)))
				}
				current, err := store.GetTrackingState(ctx, backendID, fixID)
				require.NoError(t, err)
				require.Equal(t, observation.State, current.Reports[""].State)
				require.Contains(t, current.Availability, url)
				history, err := scoped.GetRequestLogStore().List(ctx, "1")
				require.NoError(t, err)
				var verified []string
				for _, log := range history {
					if log.Event == entity.RequestEventFixAvailable {
						verified = append(verified, log.Metadata[requestlog.MetadataKeyChangeURL])
					}
				}
				require.ElementsMatch(t, []string{url, secondURL}, verified)
				failEnqueue = false
			} else if !tt.callbackFirst && !tt.dryRun {
				require.ErrorIs(t, worker.Process(ctx, delivery), interrupted)
			}
			beforeReplay := dispatchAttempts
			require.NoError(t, worker.Process(ctx, delivery))
			if tt.enqueueFailure {
				require.Positive(t, beforeReplay)
				require.Greater(t, dispatchAttempts, beforeReplay)
			}
			if !tt.callbackFirst && !tt.dryRun { // Assert recovery before a new association gets a chance to backfill.
				events, err := scoped.GetRequestLogStore().List(ctx, "1")
				require.NoError(t, err)
				var links []string
				for _, event := range events {
					if event.Event == entity.RequestEventFixAvailable {
						links = append(links, event.Metadata[requestlog.MetadataKeyChangeURL])
					}
				}
				require.ElementsMatch(t, []string{url, secondURL}, links)
			}
			if tt.callbackFirst {
				_, err := scoped.GetRequestLogStore().List(ctx, "1")
				require.ErrorIs(t, err, storage.ErrNotFound)
			}
			register("1", "task-A")
			register("1", "task-B")
			register("2", "task-C")
			require.NoError(t, worker.Process(ctx, delivery))
			for _, id := range []string{"1", "2"} {
				history, err := scoped.GetRequestLogStore().List(ctx, id)
				require.NoError(t, err)
				var accepted, fixDispatched int
				var submittedAt, dispatchedAt, availableAt int64
				var firstURL string
				found := map[string]bool{}
				for _, event := range history {
					switch event.Event {
					case entity.RequestEventFixSubmitted:
						accepted++
						if submittedAt == 0 || event.TimestampMs < submittedAt {
							submittedAt = event.TimestampMs
						}
						continue
					case entity.RequestEventFixDispatched:
						fixDispatched++
						dispatchedAt = event.TimestampMs
						require.Equal(t, backendID, event.Metadata[requestlog.MetadataKeyExecutorID])
						require.Equal(t, fixID, event.Metadata[requestlog.MetadataKeyFixID])
						continue
					}
					require.Equal(t, entity.RequestEventFixAvailable, event.Event)
					require.Equal(t, backendID, event.Metadata[requestlog.MetadataKeyExecutorID])
					require.Equal(t, fixID, event.Metadata[requestlog.MetadataKeyFixID])
					link := event.Metadata[requestlog.MetadataKeyChangeURL]
					if availableAt == 0 || event.TimestampMs < availableAt || (event.TimestampMs == availableAt && link < firstURL) {
						availableAt, firstURL = event.TimestampMs, link
					}
					_, duplicate := found[link]
					require.False(t, duplicate)
					found[link] = event.Metadata[requestlog.MetadataKeyChangeReused] == "true"
					require.Positive(t, event.TimestampMs)
				}
				require.Equal(t, 1, fixDispatched)
				summary, err := scoped.GetFixSummaryStore().Get(ctx, id, backendID, fixID)
				require.NoError(t, err)
				require.Equal(t, submittedAt, summary.SubmittedAtMs)
				require.Equal(t, dispatchedAt, summary.DispatchedAtMs)
				require.Equal(t, availableAt, summary.AvailableAtMs)
				require.Equal(t, firstURL, summary.ChangeURL)
				if id == "1" {
					require.Equal(t, 2, accepted)
				} else {
					require.Equal(t, 1, accepted)
				}
				if tt.dryRun {
					require.Empty(t, found)
				} else {
					require.Equal(t, map[string]bool{url: false, secondURL: true}, found)
				}
			}
		})
	}
	t.Run("paged membership", func(t *testing.T) {
		scoped, err := factory.For(storage.Config{QueueName: "paged"})
		require.NoError(t, err)
		store := scoped.GetFixReportStore()
		require.NoError(t, store.Create(t.Context(), entity.FixReport{Queue: "paged", ExecutorID: backendID, FixID: fixID, Payload: []byte(`{}`)}))
		for i := 0; i < 101; i++ {
			require.NoError(t, store.AssociateRequest(t.Context(), backendID, fixID, fmt.Sprintf("%03d", i)))
		}
		require.NoError(t, fixhistory.ProjectReportedFix(t.Context(), scoped, requestlog.NewMaterializer(tally.NoopScope), "paged", backendID, fixID, map[string]entity.FixAvailability{url: {}}))
		events, err := scoped.GetRequestLogStore().List(t.Context(), "100")
		require.NoError(t, err)
		require.Len(t, events, 2)
	})
}

func testMultiPhaseFixReports(t *testing.T, factory storage.Factory) {
	const queue, executorID, fixID = "phase-reports", "repair", "42"
	const shared, second = "https://example.org/pull/5", "https://example.org/pull/6"
	ctx := t.Context()
	scoped, err := factory.For(storage.Config{QueueName: queue})
	require.NoError(t, err)
	store := scoped.GetFixReportStore()
	logs := requestlog.NewMaterializer(tally.NoopScope)
	m := gomock.NewController(t)
	executors := fixermock.NewMockFactory(m)
	observer := fixermock.NewMockReportTracker(m)
	executor := struct {
		fixer.RepairExecutor
		fixer.ReportTracker
	}{fixermock.NewMockRepairExecutor(m), observer}
	executors.EXPECT().For(fixer.Config{QueueName: queue}).Return([]fixer.Registration{{ID: executorID, Executor: executor}}, nil).Times(3)
	worker := fixtrack.NewController(factory, executors, logs, pollingFixConfig(t, queue), "worker")
	process := func(id string) {
		t.Helper()
		payload, err := mq.Marshal(&mq.FixTrack{QueueName: queue, ExecutorId: executorID, FixId: fixID, ReportId: id})
		require.NoError(t, err)
		d := consumermock.NewMockDelivery(m)
		d.EXPECT().Message().Return(entityqueue.Message{Tenant: queue, Payload: payload})
		require.NoError(t, worker.Process(ctx, d))
	}
	submit := func(id, data string, observation entity.FixObservation) {
		t.Helper()
		report := entity.FixReport{Queue: queue, ExecutorID: executorID, FixID: fixID, ReportID: id, Payload: []byte(data)}
		require.NoError(t, store.Create(ctx, report))
		observer.EXPECT().ObserveFix(gomock.Any(), report).Return(observation, nil)
		process(id)
		process(id)
	}
	submit("refresh/1001/completed", `{"refresh":1001}`, entity.FixObservation{State: entity.FixStateSucceeded, ChangeURLs: []string{shared}})
	_, err = store.Get(ctx, executorID, fixID, "")
	require.ErrorIs(t, err, storage.ErrNotFound)
	request := entity.Request{Queue: queue, ID: "1"}
	require.NoError(t, fixhistory.AssociateAcceptedFix(ctx, scoped, logs, request, executorID, fixID))
	events, err := scoped.GetRequestLogStore().List(ctx, "1")
	require.NoError(t, err)
	require.Len(t, events, 2)
	var first entity.RequestLog
	for _, event := range events {
		if event.Event == entity.RequestEventFixAvailable {
			first = event
		}
	}
	require.NotEmpty(t, first.ID)
	submit("", `{"generator":true}`, entity.FixObservation{State: entity.FixStateSkipped})
	submit("refresh/1002/completed", `{"refresh":1002}`, entity.FixObservation{State: entity.FixStateSucceeded, ChangeURLs: []string{shared, second}, ExistingChangeURLs: []string{shared}})
	events, err = scoped.GetRequestLogStore().List(ctx, "1")
	require.NoError(t, err)
	require.Len(t, events, 3)
	require.Contains(t, events, first)
	current, err := store.GetTrackingState(ctx, executorID, fixID)
	require.NoError(t, err)
	require.Equal(t, entity.FixStateSkipped, current.Reports[""].State)
	require.Len(t, current.Reports, 3)
	require.EqualValues(t, 3, current.Version)
	require.False(t, current.Availability[shared].Reused)
}
