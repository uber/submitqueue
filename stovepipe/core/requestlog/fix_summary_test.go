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

package requestlog

import (
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/uber-go/tally"
	"github.com/uber/submitqueue/stovepipe/entity"
	"github.com/uber/submitqueue/stovepipe/extension/storage"
	storagemock "github.com/uber/submitqueue/stovepipe/extension/storage/mock"
	"go.uber.org/mock/gomock"
)

func TestFixSummaryProjectsOutOfOrderAndRecordsOneLatency(t *testing.T) {
	m, stores, logs, _, _ := newTestMaterializer(t)
	scope := tally.NewTestScope("request_log_materializer", nil)
	m.scope = scope
	fixes := storagemock.NewMockFixSummaryStore(gomock.NewController(t))
	stores.EXPECT().GetFixSummaryStore().Return(fixes).Times(5)
	ctx := t.Context()
	request := entity.Request{ID: testRequestID, Queue: testQueue}
	const executor, fixID, firstURL = "executor", "fix", "https://example.org/pull/1"
	milestone := func(event entity.RequestEvent, id string, at int64, url string) entity.RequestLog {
		log := NewRequestEventLog(request, event, id, map[string]string{
			MetadataKeyExecutorID: executor, MetadataKeyFixID: fixID, MetadataKeyChangeURL: url,
		})
		log.TimestampMs = at
		return log
	}
	available := milestone(entity.RequestEventFixAvailable, "pr1", testNowMs, firstURL)
	laterURL := milestone(entity.RequestEventFixAvailable, "pr2", testNowMs+1, "https://example.org/pull/2")
	dispatched := milestone(entity.RequestEventFixDispatched, "receipt", testNowMs-30_000, "")
	submitted := milestone(entity.RequestEventFixSubmitted, "issue1", testNowMs-60_000, "")
	logs.EXPECT().Create(ctx, available).Return(nil)
	logs.EXPECT().Create(ctx, submitted).Return(nil)
	logs.EXPECT().Create(ctx, dispatched).Return(nil)
	logs.EXPECT().Create(ctx, laterURL).Return(nil)
	first := entity.FixSummary{RequestID: testRequestID, ExecutorID: executor, FixID: fixID,
		AvailableAtMs: available.TimestampMs, ChangeURL: firstURL, Version: 1}
	withDispatch := first
	withDispatch.DispatchedAtMs = dispatched.TimestampMs
	withDispatch.Version = 2
	complete := withDispatch
	complete.SubmittedAtMs = submitted.TimestampMs
	persisted := complete
	persisted.Version = 3
	get := func() *gomock.Call { return fixes.EXPECT().Get(ctx, testRequestID, executor, fixID) }
	// The submission first reads a stale version; the competing dispatch write wins.
	stale := first
	stale.SubmittedAtMs = submitted.TimestampMs
	dispatchUpdate := withDispatch
	dispatchUpdate.Version = 1
	gomock.InOrder(
		get().Return(entity.FixSummary{}, storage.ErrNotFound),
		fixes.EXPECT().Create(ctx, first).Return(nil),
		get().Return(first, nil),
		fixes.EXPECT().Update(ctx, dispatchUpdate, int32(1), int32(2)).Return(nil),
		get().Return(first, nil),
		fixes.EXPECT().Update(ctx, stale, int32(1), int32(2)).Return(storage.ErrVersionMismatch),
		get().Return(withDispatch, nil),
		fixes.EXPECT().Update(ctx, complete, int32(2), int32(3)).Return(nil),
		get().Return(persisted, nil),
		get().Return(persisted, nil),
	)
	for _, log := range []entity.RequestLog{available, dispatched} {
		require.NoError(t, m.PersistLog(ctx, stores, log))
	}
	require.Empty(t, scope.Snapshot().Histograms())
	tags := "+executor=executor,queue=" + testQueue
	availableKey := "request_log_materializer.fix.available" + tags
	submittedKey := "request_log_materializer.fix.submitted" + tags
	counters := scope.Snapshot().Counters()
	require.Contains(t, counters, availableKey)
	assert.EqualValues(t, 1, counters[availableKey].Value())
	assert.NotContains(t, counters, submittedKey)
	require.NoError(t, m.PersistLog(ctx, stores, submitted))
	logs.EXPECT().Create(ctx, submitted).Return(storage.ErrAlreadyExists)
	logs.EXPECT().Get(ctx, testRequestID, submitted.ID).Return(submitted, nil)
	require.NoError(t, m.PersistLog(ctx, stores, submitted))
	require.NoError(t, m.PersistLog(ctx, stores, laterURL))
	counters = scope.Snapshot().Counters()
	for _, key := range []string{availableKey, submittedKey} {
		require.Contains(t, counters, key)
		assert.EqualValues(t, 1, counters[key].Value(), key)
	}
	key := "request_log_materializer.fix.submit_to_available" + tags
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

func TestFixSummaryRepairsProjectionOnLogReplay(t *testing.T) {
	m, stores, logs, _, _ := newTestMaterializer(t)
	scope := tally.NewTestScope("request_log_materializer", nil)
	m.scope = scope
	fixes := storagemock.NewMockFixSummaryStore(gomock.NewController(t))
	stores.EXPECT().GetFixSummaryStore().Return(fixes).Times(2)
	ctx := t.Context()
	log := NewRequestEventLog(entity.Request{ID: testRequestID, Queue: testQueue}, entity.RequestEventFixSubmitted, "issue",
		map[string]string{MetadataKeyExecutorID: "executor", MetadataKeyFixID: "fix"})
	log.TimestampMs = testNowMs
	summary := entity.FixSummary{RequestID: testRequestID, ExecutorID: "executor", FixID: "fix", SubmittedAtMs: testNowMs, Version: 1}
	projectionErr := errors.New("summary write unavailable")
	gomock.InOrder(
		logs.EXPECT().Create(ctx, log).Return(nil),
		fixes.EXPECT().Get(ctx, testRequestID, "executor", "fix").Return(entity.FixSummary{}, storage.ErrNotFound),
		fixes.EXPECT().Create(ctx, summary).Return(projectionErr),
		logs.EXPECT().Create(ctx, log).Return(storage.ErrAlreadyExists),
		logs.EXPECT().Get(ctx, testRequestID, log.ID).Return(log, nil),
		fixes.EXPECT().Get(ctx, testRequestID, "executor", "fix").Return(entity.FixSummary{}, storage.ErrNotFound),
		fixes.EXPECT().Create(ctx, summary).Return(nil),
	)
	key := "request_log_materializer.fix.submitted+executor=executor,queue=" + testQueue
	require.ErrorIs(t, m.PersistLog(ctx, stores, log), projectionErr)
	assert.NotContains(t, scope.Snapshot().Counters(), key)
	require.NoError(t, m.PersistLog(ctx, stores, log))
	counter, ok := scope.Snapshot().Counters()[key]
	require.True(t, ok)
	assert.EqualValues(t, 1, counter.Value())
}
