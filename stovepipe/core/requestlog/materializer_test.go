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

package requestlog

import (
	"context"
	"errors"
	"math"
	"strconv"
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

const (
	testQueue      = "monorepo/main"
	testRequestID  = "1"
	testRequestURI = "git://repo/head"
	testBaseURI    = "git://repo/base"
	testNowMs      = int64(1735689600000)
)

func newTestMaterializer(t *testing.T) (*materializer, *storagemock.MockStorage, *storagemock.MockRequestLogStore, *storagemock.MockRequestSummaryStore, *storagemock.MockRequestStore) {
	t.Helper()
	ctrl := gomock.NewController(t)
	stores := storagemock.NewMockStorage(ctrl)
	store := storagemock.NewMockRequestLogStore(ctrl)
	summaries := storagemock.NewMockRequestSummaryStore(ctrl)
	requests := storagemock.NewMockRequestStore(ctrl)
	acceptances := storagemock.NewMockRequestAcceptanceStore(ctrl)
	stores.EXPECT().GetRequestLogStore().Return(store).AnyTimes()
	stores.EXPECT().GetRequestSummaryStore().Return(summaries).AnyTimes()
	stores.EXPECT().GetRequestStore().Return(requests).AnyTimes()
	stores.EXPECT().GetRequestAcceptanceStore().Return(acceptances).AnyTimes()
	acceptances.EXPECT().Create(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	return &materializer{
		scope: tally.NoopScope,
		now:   func() time.Time { return time.UnixMilli(testNowMs) },
	}, stores, store, summaries, requests
}

func seededRequestSummary() entity.RequestSummary {
	return entity.RequestSummary{
		RequestID: testRequestID,
		Queue:     testQueue,
		URI:       testRequestURI,
		Version:   1,
	}
}

func expectRequestSummaryUpdate(summaries *storagemock.MockRequestSummaryStore) {
	summaries.EXPECT().Get(gomock.Any(), testRequestID).Return(seededRequestSummary(), nil)
	summaries.EXPECT().Update(gomock.Any(), gomock.Any(), int32(1), int32(2)).Return(nil)
}

func TestMaterializerPersistRequestStateLog(t *testing.T) {
	tests := []struct {
		name          string
		state         entity.RequestState
		outcomeReason entity.RequestOutcomeReason
		wantErr       bool
	}{
		{name: "accepted", state: entity.RequestStateAccepted},
		{name: "processing", state: entity.RequestStateProcessing},
		{
			name:          "superseded",
			state:         entity.RequestStateSuperseded,
			outcomeReason: entity.RequestOutcomeReasonSupersededByNewerHead,
		},
		{
			name:          "succeeded",
			state:         entity.RequestStateSucceeded,
			outcomeReason: entity.RequestOutcomeReasonBuildSucceeded,
		},
		{name: "terminal reason required", state: entity.RequestStateSucceeded, wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			materializer, stores, store, summaries, _ := newTestMaterializer(t)
			request := entity.Request{
				ID:      testRequestID,
				Queue:   testQueue,
				URI:     testRequestURI,
				State:   tt.state,
				Version: 2,
			}
			if tt.state != entity.RequestStateAccepted {
				request.BuildStrategy = entity.BuildStrategyIncrementalSinceGreen
				request.BaseURI = testBaseURI
			}
			if !tt.wantErr {
				summaries.EXPECT().Get(gomock.Any(), testRequestID).Return(seededRequestSummary(), nil)
				summaries.EXPECT().Update(gomock.Any(), gomock.Any(), int32(1), int32(2)).DoAndReturn(
					func(_ context.Context, summary entity.RequestSummary, _, _ int32) error {
						assert.Equal(t, tt.outcomeReason, summary.OutcomeReason)
						if tt.state == entity.RequestStateAccepted {
							assert.Equal(t, testNowMs, summary.AcceptedAtMs)
						} else {
							assert.Zero(t, summary.AcceptedAtMs)
						}
						return nil
					},
				)
				store.EXPECT().Create(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, entry entity.RequestLog) error {
					assert.NotEmpty(t, entry.ID)
					assert.Equal(t, testNowMs, entry.TimestampMs)
					assert.Equal(t, testQueue, entry.Queue)
					assert.Equal(t, testRequestID, entry.RequestID)
					assert.Equal(t, tt.state, entry.State)
					assert.Equal(t, int32(2), entry.RequestVersion)
					assert.Equal(t, tt.outcomeReason, entry.OutcomeReason)
					baseURI, hasBaseURI := entry.Metadata[MetadataKeyBaseURI]
					assert.Equal(t, tt.state != entity.RequestStateAccepted, hasBaseURI)
					if hasBaseURI {
						assert.Equal(t, testBaseURI, baseURI)
					}
					require.NoError(t, entry.Validate())
					return nil
				})
			}

			log := NewRequestStateLog(request, tt.outcomeReason)
			err := materializer.PersistLog(context.Background(), stores, log)
			if tt.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestMaterializerExistingIdenticalOccurrenceIsSuccess(t *testing.T) {
	materializer, stores, store, summaries, _ := newTestMaterializer(t)
	request := entity.Request{ID: testRequestID, Queue: testQueue, URI: testRequestURI, State: entity.RequestStateAccepted, Version: 1}

	var candidate entity.RequestLog
	store.EXPECT().Create(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, entry entity.RequestLog) error {
		candidate = entry
		return storage.ErrAlreadyExists
	})
	store.EXPECT().Get(gomock.Any(), testRequestID, gomock.Any()).DoAndReturn(
		func(_ context.Context, _ string, entryID string) (entity.RequestLog, error) {
			stored := candidate
			stored.ID = entryID
			stored.TimestampMs = candidate.TimestampMs - 1000
			stored.Metadata = map[string]string{}
			return stored, nil
		},
	)
	current := seededRequestSummary()
	current.State = entity.RequestStateAccepted
	current.RequestVersion = 1
	current.StateTimestampMs = testNowMs - 1000
	current.AcceptedAtMs = testNowMs - 1000
	current.Version = 2
	summaries.EXPECT().Get(gomock.Any(), testRequestID).Return(current, nil)

	require.NoError(t, materializer.PersistLog(context.Background(), stores, NewRequestStateLog(request, entity.RequestOutcomeReasonUnknown)))
}

func TestMaterializerDuplicateProjectsRetainedMetadata(t *testing.T) {
	materializer, stores, requestLogs, summaries, _ := newTestMaterializer(t)
	candidate := NewRequestStateLog(entity.Request{
		ID: testRequestID, Queue: testQueue, URI: testRequestURI,
		BuildStrategy: entity.BuildStrategyIncrementalSinceGreen, BaseURI: "git://repo/new-base",
		State: entity.RequestStateProcessing, Version: 2,
	}, entity.RequestOutcomeReasonUnknown)
	stored := candidate
	stored.TimestampMs = testNowMs - 1000
	stored.Metadata = map[string]string{}

	requestLogs.EXPECT().Create(gomock.Any(), gomock.Any()).Return(storage.ErrAlreadyExists)
	requestLogs.EXPECT().Get(gomock.Any(), testRequestID, candidate.ID).Return(stored, nil)
	current := seededRequestSummary()
	current.BaseURI = testBaseURI
	current.State = entity.RequestStateAccepted
	current.RequestVersion = 1
	current.StateTimestampMs = testNowMs - 2000
	current.Version = 3
	summaries.EXPECT().Get(gomock.Any(), testRequestID).Return(current, nil)
	summaries.EXPECT().Update(gomock.Any(), gomock.Any(), int32(3), int32(4)).DoAndReturn(
		func(_ context.Context, updated entity.RequestSummary, _, _ int32) error {
			assert.Equal(t, testBaseURI, updated.BaseURI)
			assert.Equal(t, stored.TimestampMs, updated.StateTimestampMs)
			return nil
		},
	)

	require.NoError(t, materializer.PersistLog(context.Background(), stores, candidate))
}

func TestMaterializerPreservesSuppliedTimestamp(t *testing.T) {
	materializer, stores, store, summaries, _ := newTestMaterializer(t)
	log := NewRequestStateLog(
		entity.Request{ID: testRequestID, Queue: testQueue, URI: testRequestURI, State: entity.RequestStateAccepted, Version: 1},
		entity.RequestOutcomeReasonUnknown,
	)
	log.TimestampMs = testNowMs - 1000
	store.EXPECT().Create(gomock.Any(), log).Return(nil)
	expectRequestSummaryUpdate(summaries)

	require.NoError(t, materializer.PersistLog(context.Background(), stores, log))
}

func TestMaterializerExistingConflictingOccurrenceFails(t *testing.T) {
	materializer, stores, store, _, _ := newTestMaterializer(t)
	request := entity.Request{ID: testRequestID, Queue: testQueue, URI: testRequestURI, State: entity.RequestStateSucceeded, Version: 3}

	var candidate entity.RequestLog
	store.EXPECT().Create(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, entry entity.RequestLog) error {
		candidate = entry
		return storage.ErrAlreadyExists
	})
	store.EXPECT().Get(gomock.Any(), testRequestID, gomock.Any()).DoAndReturn(
		func(context.Context, string, string) (entity.RequestLog, error) {
			stored := candidate
			stored.OutcomeReason = entity.RequestOutcomeReasonBuildFailed
			return stored, nil
		},
	)

	require.Error(t, materializer.PersistLog(context.Background(), stores, NewRequestStateLog(request, entity.RequestOutcomeReasonBuildSucceeded)))
}

func TestMaterializerStorageFailures(t *testing.T) {
	tests := []struct {
		name  string
		setup func(*storagemock.MockRequestLogStore)
	}{
		{
			name: "create",
			setup: func(store *storagemock.MockRequestLogStore) {
				store.EXPECT().Create(gomock.Any(), gomock.Any()).Return(errors.New("create"))
			},
		},
		{
			name: "reload duplicate",
			setup: func(store *storagemock.MockRequestLogStore) {
				store.EXPECT().Create(gomock.Any(), gomock.Any()).Return(storage.ErrAlreadyExists)
				store.EXPECT().Get(gomock.Any(), testRequestID, gomock.Any()).Return(entity.RequestLog{}, errors.New("get"))
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			materializer, stores, store, _, _ := newTestMaterializer(t)
			tt.setup(store)
			log := NewRequestStateLog(entity.Request{
				ID: testRequestID, Queue: testQueue, URI: testRequestURI, State: entity.RequestStateAccepted, Version: 1,
			}, entity.RequestOutcomeReasonUnknown)
			err := materializer.PersistLog(context.Background(), stores, log)
			require.Error(t, err)
		})
	}
}

func TestNewRequestStateLogBuildSelectionMetadata(t *testing.T) {
	tests := []struct {
		name        string
		strategy    entity.BuildStrategy
		baseURI     string
		wantPresent bool
		wantBaseURI string
	}{
		{name: "not selected"},
		{name: "full build", strategy: entity.BuildStrategyFull, wantPresent: true},
		{name: "full build ignores stale baseline", strategy: entity.BuildStrategyFull, baseURI: testBaseURI, wantPresent: true},
		{name: "incremental", strategy: entity.BuildStrategyIncrementalSinceGreen, baseURI: testBaseURI, wantPresent: true, wantBaseURI: testBaseURI},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			log := NewRequestStateLog(entity.Request{
				ID: testRequestID, Queue: testQueue, URI: testRequestURI,
				BuildStrategy: tt.strategy, BaseURI: tt.baseURI,
				State: entity.RequestStateAccepted, Version: 1,
			}, entity.RequestOutcomeReasonUnknown)
			baseURI, ok := log.Metadata[MetadataKeyBaseURI]
			assert.Equal(t, tt.wantPresent, ok)
			assert.Equal(t, tt.wantBaseURI, baseURI)
		})
	}
}

func TestNewRequestStateLogStableID(t *testing.T) {
	request := entity.Request{ID: testRequestID, Queue: testQueue, URI: testRequestURI, State: entity.RequestStateAccepted, Version: 1}
	first := NewRequestStateLog(request, entity.RequestOutcomeReasonUnknown)
	retry := NewRequestStateLog(request, entity.RequestOutcomeReasonUnknown)
	request.Version++
	next := NewRequestStateLog(request, entity.RequestOutcomeReasonUnknown)

	assert.Equal(t, "state/1", first.ID)
	assert.Equal(t, first.ID, retry.ID)
	assert.NotEqual(t, first.ID, next.ID)
}

func TestAdmissionEventIdentitySurvivesRequestUpdates(t *testing.T) {
	request := entity.Request{ID: testRequestID, Queue: testQueue, State: entity.RequestStateProcessing, Version: 2}
	first := NewRequestEventLog(request, entity.RequestEventAdmitted, request.ID, nil)
	request.Version++
	request.BuildID = "build-1"
	retry := NewRequestEventLog(request, entity.RequestEventAdmitted, request.ID, nil)

	assert.Equal(t, "event/admitted/"+testRequestID, first.ID)
	assert.Equal(t, first, retry)
}

func TestNewRequestEventLogStableID(t *testing.T) {
	request := entity.Request{ID: testRequestID, Queue: testQueue, State: entity.RequestStateProcessing, Version: 2}
	metadata := map[string]string{MetadataKeyBuildID: "bk-1"}
	first := NewRequestEventLog(request, entity.RequestEventBuildTriggered, "bk-1", metadata)
	retry := NewRequestEventLog(request, entity.RequestEventBuildTriggered, "bk-1", metadata)
	next := NewRequestEventLog(request, entity.RequestEventBuildFinished, "bk-1", metadata)

	assert.Equal(t, "event/build_triggered/bk-1", first.ID)
	assert.Equal(t, first.ID, retry.ID)
	assert.NotEqual(t, first.ID, next.ID)
	assert.Equal(t, testQueue, first.Queue)
	assert.Equal(t, testRequestID, first.RequestID)
	assert.Equal(t, entity.RequestEventBuildTriggered, first.Event)
	assert.Empty(t, first.State)
	assert.Zero(t, first.RequestVersion)
	assert.Empty(t, first.OutcomeReason)
	assert.Equal(t, metadata, first.Metadata)
}

func TestSameSemanticOccurrenceMetadata(t *testing.T) {
	base := entity.RequestLog{ID: "log/1", Queue: testQueue, RequestID: testRequestID, State: entity.RequestStateAccepted, RequestVersion: 1}
	stored := base
	stored.Metadata = map[string]string{}
	assert.True(t, sameSemanticOccurrence(stored, base))

	stored.Metadata["source"] = "hook"
	assert.True(t, sameSemanticOccurrence(stored, base))

	candidate := base
	candidate.Metadata = map[string]string{"source": "ingest"}
	assert.False(t, sameSemanticOccurrence(stored, candidate))

	candidate.Metadata["source"] = "hook"
	candidate.Metadata["new_key"] = "new_value"
	stored.Metadata["new_key"] = "new_value"
	assert.True(t, sameSemanticOccurrence(stored, candidate))
}

func TestMaterializerMetricsIncludeContextTags(t *testing.T) {
	ctrl := gomock.NewController(t)
	scope := tally.NewTestScope("test", nil)
	materializer := &materializer{
		scope: scope,
		now:   func() time.Time { return time.UnixMilli(testNowMs) },
	}
	stores := storagemock.NewMockStorage(ctrl)
	store := storagemock.NewMockRequestLogStore(ctrl)
	summaries := storagemock.NewMockRequestSummaryStore(ctrl)
	acceptances := storagemock.NewMockRequestAcceptanceStore(ctrl)
	stores.EXPECT().GetRequestLogStore().Return(store)
	stores.EXPECT().GetRequestSummaryStore().Return(summaries)
	stores.EXPECT().GetRequestAcceptanceStore().Return(acceptances)
	acceptances.EXPECT().Create(gomock.Any(), entity.RequestAcceptance{
		Queue: testQueue, RequestID: testRequestID, AcceptedAtMs: testNowMs,
	}).Return(nil)
	store.EXPECT().Create(gomock.Any(), gomock.Any()).Return(nil)
	expectRequestSummaryUpdate(summaries)
	ctx := metrics.WithContextTags(context.Background(), metrics.NewTag("queue", testQueue))

	log := NewRequestStateLog(entity.Request{
		ID: testRequestID, Queue: testQueue, URI: testRequestURI, State: entity.RequestStateAccepted, Version: 1,
	}, entity.RequestOutcomeReasonUnknown)
	require.NoError(t, materializer.PersistLog(ctx, stores, log))

	counter, ok := scope.Snapshot().Counters()["test.persist.created+queue=monorepo/main"]
	require.True(t, ok)
	assert.EqualValues(t, 1, counter.Value())
}

func TestMaterializerRetainsOtherEventsWithoutProjectingSummary(t *testing.T) {
	for _, event := range []entity.RequestEvent{
		entity.RequestEventBuildTriggered,
		entity.RequestEventBuildFinished,
		entity.RequestEventValidationFactRecorded,
		entity.RequestEventBuildAnalysisAbandoned,
		entity.RequestEventIssueTrackingAbandoned,
	} {
		t.Run(string(event), func(t *testing.T) {
			materializer, stores, logs, _, _ := newTestMaterializer(t)
			log := NewRequestEventLog(entity.Request{ID: testRequestID, Queue: testQueue}, event, "test", nil)
			logs.EXPECT().Create(gomock.Any(), gomock.Any()).Return(nil)
			require.NoError(t, materializer.PersistLog(context.Background(), stores, log))
		})
	}
}

func TestLifecycleEventsRemainHistoryOnlyAndDeduplicate(t *testing.T) {
	for _, event := range []entity.RequestEvent{
		entity.RequestEventAdmitted, entity.RequestEventBuildAnalysisCompleted, entity.RequestEventIssuesReconciled,
		entity.RequestEventIssueTrackingAbandoned, entity.RequestEventFixSubmitted,
		entity.RequestEventFixAvailable, entity.RequestEventFixSubmissionSkipped, entity.RequestEventFixSubmissionAbandoned,
	} {
		t.Run(string(event), func(t *testing.T) {
			m, stores, logs, _, _ := newTestMaterializer(t)
			request := entity.Request{ID: testRequestID, Queue: testQueue, State: entity.RequestStateFailed, Version: 3}
			candidate := NewRequestEventLog(request, event, "occurrence/1", map[string]string{MetadataKeyBuildID: "build/1"})
			stored := candidate
			stored.TimestampMs = testNowMs
			gomock.InOrder(
				logs.EXPECT().Create(gomock.Any(), stored).Return(nil),
				logs.EXPECT().Create(gomock.Any(), gomock.Any()).Return(storage.ErrAlreadyExists),
				logs.EXPECT().Get(gomock.Any(), testRequestID, candidate.ID).Return(stored, nil),
			)
			require.NoError(t, m.PersistLog(context.Background(), stores, candidate))
			m.now = func() time.Time { return time.UnixMilli(testNowMs + 1000) }
			require.NoError(t, m.PersistLog(context.Background(), stores, candidate))
			require.Empty(t, candidate.State)
			require.Zero(t, candidate.RequestVersion)
			require.Empty(t, candidate.OutcomeReason)
		})
	}
}

func TestProjectResultMetrics(t *testing.T) {
	tests := []struct {
		name           string
		count          int
		broken         int
		countBucket    float64
		brokenBucket   float64
		fractionBucket float64
	}{
		{name: "mixed", count: 100, broken: 5, countBucket: 100, brokenBucket: 5, fractionBucket: 0.05},
		{name: "one broken among thousands", count: 5000, broken: 1, countBucket: 5000, brokenBucket: 1, fractionBucket: 0.0002},
		{name: "two broken among thousands", count: 5000, broken: 2, countBucket: 5000, brokenBucket: 2, fractionBucket: 0.0005},
		{name: "green", count: 25, countBucket: 25},
		{name: "broken", count: 5, broken: 5, countBucket: 5, brokenBucket: 5, fractionBucket: 1},
		{name: "empty"},
		{name: "large", count: 10000, broken: 2000, countBucket: 10000, brokenBucket: 2500, fractionBucket: 0.25},
		{name: "overflow", count: 100000, broken: 60000, countBucket: math.MaxFloat64, brokenBucket: math.MaxFloat64, fractionBucket: 0.75},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			m, stores, logs, summaries, _ := newTestMaterializer(t)
			scope := tally.NewTestScope("request_log_materializer", nil)
			m.scope = scope
			ctx := metrics.WithContextTags(context.Background(), metrics.NewTag("queue", testQueue))
			log := NewRequestEventLog(entity.Request{ID: testRequestID, Queue: testQueue},
				entity.RequestEventProjectFactsRecorded, "all", map[string]string{
					MetadataKeyProjectFactCount:       strconv.Itoa(tt.count),
					MetadataKeyBrokenProjectFactCount: strconv.Itoa(tt.broken),
				})
			log.TimestampMs = testNowMs

			gomock.InOrder(
				logs.EXPECT().Create(gomock.Any(), log).Return(nil),
				logs.EXPECT().Create(gomock.Any(), log).Return(storage.ErrAlreadyExists),
			)
			logs.EXPECT().Get(gomock.Any(), testRequestID, log.ID).Return(log, nil)
			current := seededRequestSummary()
			summaries.EXPECT().Get(gomock.Any(), testRequestID).DoAndReturn(
				func(context.Context, string) (entity.RequestSummary, error) { return current, nil },
			).Times(2)
			if tt.count > 0 {
				summaries.EXPECT().Update(gomock.Any(), gomock.Any(), int32(1), int32(2)).DoAndReturn(
					func(_ context.Context, summary entity.RequestSummary, _, version int32) error {
						current = summary
						current.Version = version
						return nil
					},
				)
			}

			require.NoError(t, m.PersistLog(ctx, stores, log))
			require.NoError(t, m.PersistLog(ctx, stores, log))

			snapshot := scope.Snapshot()
			prefix := "request_log_materializer.project_analysis."
			for status, want := range map[string]int{"green": tt.count - tt.broken, "broken": tt.broken} {
				key := prefix + "project_results+queue=" + testQueue + ",status=" + status
				require.Contains(t, snapshot.Counters(), key)
				assert.EqualValues(t, want, snapshot.Counters()[key].Value())
			}
			key := prefix + "requests_with_broken_projects+queue=" + testQueue
			if tt.broken > 0 {
				require.Contains(t, snapshot.Counters(), key)
				assert.EqualValues(t, 1, snapshot.Counters()[key].Value())
			} else {
				assert.NotContains(t, snapshot.Counters(), key)
			}

			buckets := map[string]float64{
				"project_results_per_request": tt.countBucket,
				"broken_projects_per_request": tt.brokenBucket,
			}
			fractionKey := prefix + "broken_project_fraction_per_request+queue=" + testQueue
			if tt.count > 0 {
				buckets["broken_project_fraction_per_request"] = tt.fractionBucket
			} else {
				assert.NotContains(t, snapshot.Histograms(), fractionKey)
			}
			for name, bucket := range buckets {
				key := prefix + name + "+queue=" + testQueue
				require.Contains(t, snapshot.Histograms(), key)
				values := snapshot.Histograms()[key].Values()
				assert.EqualValues(t, 1, values[bucket], name)
				var total int64
				for _, count := range values {
					total += count
				}
				assert.EqualValues(t, 1, total, name)
			}
		})
	}
}

func TestProjectResultMetricsPersistenceFailures(t *testing.T) {
	for _, failCreate := range []bool{true, false} {
		name := "projection failure"
		if failCreate {
			name = "log failure"
		}
		t.Run(name, func(t *testing.T) {
			m, stores, logs, summaries, _ := newTestMaterializer(t)
			scope := tally.NewTestScope("test", nil)
			m.scope = scope
			log := NewRequestEventLog(entity.Request{ID: testRequestID, Queue: testQueue},
				entity.RequestEventProjectFactsRecorded, "all", map[string]string{
					MetadataKeyProjectFactCount: "10", MetadataKeyBrokenProjectFactCount: "2",
				})
			log.TimestampMs = testNowMs
			failure := errors.New("storage unavailable")

			if failCreate {
				gomock.InOrder(
					logs.EXPECT().Create(gomock.Any(), log).Return(failure),
					logs.EXPECT().Create(gomock.Any(), log).Return(nil),
				)
			} else {
				gomock.InOrder(
					logs.EXPECT().Create(gomock.Any(), log).Return(nil),
					logs.EXPECT().Create(gomock.Any(), log).Return(storage.ErrAlreadyExists),
				)
				logs.EXPECT().Get(gomock.Any(), testRequestID, log.ID).Return(log, nil)
				summaries.EXPECT().Get(gomock.Any(), testRequestID).Return(entity.RequestSummary{}, failure)
			}
			summaries.EXPECT().Get(gomock.Any(), testRequestID).Return(seededRequestSummary(), nil)
			summaries.EXPECT().Update(gomock.Any(), gomock.Any(), int32(1), int32(2)).Return(nil)

			require.ErrorIs(t, m.PersistLog(context.Background(), stores, log), failure)
			key := "test.project_analysis.requests_with_broken_projects+"
			if failCreate {
				assert.NotContains(t, scope.Snapshot().Counters(), key)
			} else {
				require.Contains(t, scope.Snapshot().Counters(), key)
				assert.EqualValues(t, 1, scope.Snapshot().Counters()[key].Value())
			}

			require.NoError(t, m.PersistLog(context.Background(), stores, log))
			require.Contains(t, scope.Snapshot().Counters(), key)
			assert.EqualValues(t, 1, scope.Snapshot().Counters()[key].Value())
			key = "test.project_analysis.broken_projects_per_request+"
			require.Contains(t, scope.Snapshot().Histograms(), key)
			assert.EqualValues(t, 1, scope.Snapshot().Histograms()[key].Values()[2])
		})
	}
}

func TestProjectResultMetricsExcludeMissingOrInvalidResults(t *testing.T) {
	for _, tt := range []struct {
		name     string
		event    entity.RequestEvent
		metadata map[string]string
		wantErr  bool
	}{
		{name: "incomplete validation", event: entity.RequestEventBuildAnalysisCompleted, metadata: map[string]string{MetadataKeyValidationComplete: "false"}},
		{name: "missing counts", event: entity.RequestEventProjectFactsRecorded, wantErr: true},
		{name: "broken exceeds total", event: entity.RequestEventProjectFactsRecorded, metadata: map[string]string{MetadataKeyProjectFactCount: "1", MetadataKeyBrokenProjectFactCount: "2"}, wantErr: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			m, stores, logs, summaries, _ := newTestMaterializer(t)
			scope := tally.NewTestScope("test", nil)
			m.scope = scope
			log := NewRequestEventLog(entity.Request{ID: testRequestID, Queue: testQueue}, tt.event, "test", tt.metadata)
			logs.EXPECT().Create(gomock.Any(), gomock.Any()).Return(nil)
			if tt.wantErr {
				summaries.EXPECT().Get(gomock.Any(), testRequestID).Return(seededRequestSummary(), nil)
			}

			err := m.PersistLog(context.Background(), stores, log)
			if tt.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			for key := range scope.Snapshot().Counters() {
				assert.NotContains(t, key, ".project_analysis.")
			}
			assert.Empty(t, scope.Snapshot().Histograms())
		})
	}
}

func TestRequestStateLogProjectAnalysisDecision(t *testing.T) {
	enabled, disabled := true, false
	for _, decision := range []*bool{nil, &enabled, &disabled} {
		request := entity.Request{ProjectAnalysisEnabled: decision}
		log := NewRequestStateLog(request, entity.RequestOutcomeReasonUnknown)
		value, present := log.Metadata[MetadataKeyProjectAnalysisEnabled]
		if decision == nil {
			require.False(t, present)
		} else {
			require.True(t, present)
			require.Equal(t, strconv.FormatBool(*decision), value)
		}
	}
}

func TestFixAvailabilityLatency(t *testing.T) {
	m, stores, logs, _, _ := newTestMaterializer(t)
	scope := tally.NewTestScope("request_log_materializer", nil)
	m.scope = scope
	ctx := t.Context()
	request := entity.Request{ID: testRequestID, Queue: testQueue}
	metadata := map[string]string{MetadataKeyExecutorID: "executor", MetadataKeyFixID: "fix"}
	submitted := NewRequestEventLog(request, entity.RequestEventFixSubmitted, "issue1", metadata)
	submitted.TimestampMs = testNowMs - 60_000
	laterSubmission := NewRequestEventLog(request, entity.RequestEventFixSubmitted, "issue2", metadata)
	laterSubmission.TimestampMs = testNowMs - 10_000
	otherFix := NewRequestEventLog(request, entity.RequestEventFixSubmitted, "issue3",
		map[string]string{MetadataKeyExecutorID: "executor", MetadataKeyFixID: "other"})
	otherFix.TimestampMs = testNowMs - 120_000
	available := NewRequestEventLog(request, entity.RequestEventFixAvailable, "pr1", metadata)
	available.TimestampMs = testNowMs
	laterURL := NewRequestEventLog(request, entity.RequestEventFixAvailable, "pr2", metadata)
	laterURL.TimestampMs = testNowMs + 1
	gomock.InOrder(
		logs.EXPECT().Create(ctx, available).Return(nil),
		logs.EXPECT().List(ctx, testRequestID).Return([]entity.RequestLog{otherFix, submitted, laterSubmission, available}, nil),
		logs.EXPECT().Create(ctx, available).Return(storage.ErrAlreadyExists),
		logs.EXPECT().Get(ctx, testRequestID, available.ID).Return(available, nil),
		logs.EXPECT().Create(ctx, laterURL).Return(nil),
		logs.EXPECT().List(ctx, testRequestID).Return([]entity.RequestLog{otherFix, submitted, laterSubmission, available, laterURL}, nil),
	)
	for _, log := range []entity.RequestLog{available, available, laterURL} {
		require.NoError(t, m.PersistLog(ctx, stores, log))
	}
	key := "request_log_materializer.fix.submit_to_available+executor=executor,queue=" + testQueue + ",reused=false"
	histograms := scope.Snapshot().Histograms()
	require.Len(t, histograms, 1)
	require.Contains(t, histograms, key)
	buckets := histograms[key].Durations()
	assert.EqualValues(t, 1, buckets[time.Minute])
	var samples int64
	for _, count := range buckets {
		samples += count
	}
	assert.EqualValues(t, 1, samples)
}
