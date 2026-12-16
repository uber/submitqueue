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

package openissuemetrics

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/uber-go/tally"
	"github.com/uber/submitqueue/stovepipe/core/requestlog"
	"github.com/uber/submitqueue/stovepipe/entity"
	"github.com/uber/submitqueue/stovepipe/extension/storage"
	storagemock "github.com/uber/submitqueue/stovepipe/extension/storage/mock"
	"go.uber.org/mock/gomock"
)

const (
	_testNowMs      = int64(1_700_000_000_123)
	_testQueue      = "example-queue"
	_counterPrefix  = "stovepipe.openissuemetrics."
	_queueTagSuffix = "+queue=example-queue"
)

type taskMocks struct {
	stores     *storagemock.MockFactory
	store      *storagemock.MockStorage
	openIssues *storagemock.MockOpenIssueStore
	summaries  *storagemock.MockIssueSummaryStore
	requests   *storagemock.MockRequestStore
	logs       *storagemock.MockRequestLogStore
	listActive *gomock.Call
}

func newTestTask(t *testing.T, ctrl *gomock.Controller) (*task, taskMocks, tally.TestScope) {
	t.Helper()

	m := taskMocks{
		stores:     storagemock.NewMockFactory(ctrl),
		store:      storagemock.NewMockStorage(ctrl),
		openIssues: storagemock.NewMockOpenIssueStore(ctrl),
		summaries:  storagemock.NewMockIssueSummaryStore(ctrl),
	}
	active := storagemock.NewMockActiveRequestStore(ctrl)
	m.requests = storagemock.NewMockRequestStore(ctrl)
	m.logs = storagemock.NewMockRequestLogStore(ctrl)
	checkpoint := storagemock.NewMockIssueTrackingStore(ctrl)
	m.store.EXPECT().GetActiveRequestStore().Return(active).AnyTimes()
	m.store.EXPECT().GetRequestStore().Return(m.requests).AnyTimes()
	m.store.EXPECT().GetRequestLogStore().Return(m.logs).AnyTimes()
	m.store.EXPECT().GetIssueTrackingStore().Return(checkpoint).AnyTimes()
	checkpoint.EXPECT().Get(gomock.Any()).Return(entity.IssueTrackingState{}, storage.ErrNotFound).AnyTimes()
	m.listActive = active.EXPECT().List(gomock.Any(), gomock.Any(), gomock.Any()).Return(nil, nil).AnyTimes()
	scope := tally.NewTestScope("stovepipe", nil)
	c := NewTask(scope, m.stores).(*task)
	c.now = func() time.Time { return time.UnixMilli(_testNowMs) }
	return c, m, scope
}

func TestIssueAgeObserve(t *testing.T) {
	t.Parallel()

	t.Run("open issues without queue health dependencies", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		c, m, scope := newTestTask(t, ctrl)
		m.stores.EXPECT().For(storage.Config{QueueName: _testQueue}).Return(m.store, nil)
		m.store.EXPECT().GetOpenIssueStore().Return(m.openIssues)
		m.store.EXPECT().GetIssueSummaryStore().Return(m.summaries)
		expectIssuePage(m, storage.OpenIssueRange{Limit: _issuePageSize},
			[]entity.IssueSummary{openIssueSummary("buildtest", "unit", time.Hour)})

		require.NoError(t, c.Observe(context.Background(), _testQueue))
		assertIssueGauge(t, scope.Snapshot(), "open_issues", 1, nil)
	})

	t.Run("missing queue", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		c, _, scope := newTestTask(t, ctrl)
		require.Error(t, c.Observe(context.Background(), ""))
		assert.Empty(t, scope.Snapshot().Gauges())
	})

	t.Run("storage unavailable", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		c, m, scope := newTestTask(t, ctrl)
		m.stores.EXPECT().For(storage.Config{QueueName: _testQueue}).Return(nil, assert.AnError)
		require.ErrorIs(t, c.Observe(context.Background(), _testQueue), assert.AnError)
		assert.Empty(t, scope.Snapshot().Gauges())
		assertCounter(t, scope.Snapshot(), "issue_snapshot_storage_errors")
	})
}

func openIssueSummary(task, unit string, age time.Duration) entity.IssueSummary {
	return entity.IssueSummary{
		TaskID: task, UnitID: unit, Status: entity.IssueStatusOpen,
		FirstSeenBuildID: "build/1", BuildID: "build/1", RequestID: "1",
		ChangedAtMs: time.UnixMilli(_testNowMs).Add(-age).UnixMilli(), Version: 1,
	}
}

func expectIssuePage(m taskMocks, bounds storage.OpenIssueRange, summaries []entity.IssueSummary) {
	page := make([]entity.OpenIssue, 0, len(summaries))
	for _, summary := range summaries {
		page = append(page, entity.OpenIssue{
			TaskID: summary.TaskID, UnitID: summary.UnitID, FirstSeenBuildID: summary.FirstSeenBuildID,
		})
		m.summaries.EXPECT().Get(gomock.Any(), summary.TaskID, summary.UnitID).Return(summary, nil)
	}
	m.openIssues.EXPECT().List(gomock.Any(), bounds).Return(page, nil)
}

func assertIssueGauge(t *testing.T, snapshot tally.Snapshot, name string, want float64, tags map[string]string) {
	t.Helper()

	tagsWithQueue := map[string]string{"queue": _testQueue}
	for key, value := range tags {
		tagsWithQueue[key] = value
	}
	var matches int
	for _, gauge := range snapshot.Gauges() {
		if gauge.Name() == _counterPrefix+name && assert.ObjectsAreEqual(tagsWithQueue, gauge.Tags()) {
			assert.Equal(t, want, gauge.Value(), "%s %v", name, tags)
			matches++
		}
	}
	require.Equal(t, 1, matches, "missing gauge %s %v", name, tags)
}

func TestObserveIssues_AgeDistribution(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	c, m, scope := newTestTask(t, ctrl)
	m.store.EXPECT().GetOpenIssueStore().Return(m.openIssues)
	m.store.EXPECT().GetIssueSummaryStore().Return(m.summaries)

	var summaries []entity.IssueSummary
	ages := []time.Duration{0}
	for _, boundary := range _issueAgeBuckets {
		ages = append(ages, boundary-time.Millisecond, boundary)
	}
	ages = append(ages, 60*24*time.Hour)
	for i, age := range ages {
		summaries = append(summaries, openIssueSummary("buildtest", fmt.Sprintf("unit/%03d", i), age))
	}
	summaries = append(summaries, openIssueSummary("buildtest", "", 2*time.Hour))
	expectIssuePage(m, storage.OpenIssueRange{Limit: _issuePageSize}, summaries)

	require.NoError(t, c.observeIssues(context.Background(), _testQueue, m.store))

	snapshot := scope.Snapshot()
	require.Len(t, snapshot.Gauges(), len(_issueAgeBuckets)+5)
	assertIssueGauge(t, snapshot, "open_issues", float64(len(summaries)), nil)
	assertIssueGauge(t, snapshot, "oldest_open_issue_timestamp_seconds", float64(_testNowMs-(60*24*time.Hour).Milliseconds())/1000, nil)
	assertIssueGauge(t, snapshot, "issue_snapshot_timestamp_seconds", float64(_testNowMs)/1000, nil)

	lower := time.Duration(0)
	for i := 0; i <= len(_issueAgeBuckets); i++ {
		label := lower.String() + "_plus"
		want := float64(2)
		if i < len(_issueAgeBuckets) {
			upper := _issueAgeBuckets[i]
			label = lower.String() + "_to_" + upper.String()
			if lower == 2*time.Hour {
				want++
			}
			lower = upper
		}
		assertIssueGauge(t, snapshot, "open_issues_by_age", want, map[string]string{"age_bucket": label})
	}

	var successCount int64
	for _, histogram := range snapshot.Histograms() {
		if histogram.Name() == _counterPrefix+"issue_snapshot.finish" && histogram.Tags()["result"] == "success" {
			for _, count := range histogram.Durations() {
				successCount += count
			}
		}
	}
	assert.EqualValues(t, 1, successCount)
}

func TestObserveIssues_PaginatesPastStaleEntries(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	c, m, scope := newTestTask(t, ctrl)
	m.store.EXPECT().GetOpenIssueStore().Return(m.openIssues)
	m.store.EXPECT().GetIssueSummaryStore().Return(m.summaries)

	page := make([]entity.OpenIssue, 0, _issuePageSize)
	for i := 0; i < _issuePageSize; i++ {
		unit := fmt.Sprintf("unit/%03d", i)
		page = append(page, entity.OpenIssue{TaskID: "buildtest", UnitID: unit, FirstSeenBuildID: "old"})
		summary := openIssueSummary("buildtest", unit, time.Hour)
		if i%2 == 0 {
			summary.Status = entity.IssueStatusClosed
		}
		m.summaries.EXPECT().Get(gomock.Any(), "buildtest", unit).Return(summary, nil)
	}
	bounds := storage.OpenIssueRange{Limit: _issuePageSize}
	m.openIssues.EXPECT().List(gomock.Any(), bounds).Return(page, nil)

	bounds.After = storage.OpenIssueCursor{TaskID: "buildtest", UnitID: "unit/199"}
	reopened := openIssueSummary("buildtest", "unit/200", 5*time.Minute)
	reopened.FirstSeenBuildID = "build/2"
	reopened.BuildID = "build/2"
	expectIssuePage(m, bounds, []entity.IssueSummary{reopened})

	require.NoError(t, c.observeIssues(context.Background(), _testQueue, m.store))

	assertIssueGauge(t, scope.Snapshot(), "open_issues", 1, nil)
	assertIssueGauge(t, scope.Snapshot(), "oldest_open_issue_timestamp_seconds", float64(reopened.ChangedAtMs)/1000, nil)
}

func TestObserveIssues_EmptyBacklogClearsPreviousSeries(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	c, m, scope := newTestTask(t, ctrl)
	m.store.EXPECT().GetOpenIssueStore().Return(m.openIssues).Times(2)
	m.store.EXPECT().GetIssueSummaryStore().Return(m.summaries).Times(2)

	bounds := storage.OpenIssueRange{Limit: _issuePageSize}
	first := openIssueSummary("buildtest", "unit", time.Hour)
	expectIssuePage(m, bounds, []entity.IssueSummary{first})
	require.NoError(t, c.observeIssues(context.Background(), _testQueue, m.store))

	m.openIssues.EXPECT().List(gomock.Any(), bounds).Return(nil, nil)
	c.now = func() time.Time { return time.UnixMilli(_testNowMs).Add(time.Minute) }
	require.NoError(t, c.observeIssues(context.Background(), _testQueue, m.store))

	snapshot := scope.Snapshot()
	for _, gauge := range snapshot.Gauges() {
		if gauge.Name() != _counterPrefix+"issue_snapshot_timestamp_seconds" {
			assert.Zero(t, gauge.Value(), "%s %v", gauge.Name(), gauge.Tags())
		}
	}
	assertIssueGauge(t, snapshot, "open_issues", 0, nil)
	assertIssueGauge(t, snapshot, "issue_snapshot_timestamp_seconds", float64(_testNowMs)/1000+60, nil)
}

func TestObserveIssues_LaterPageFailureDiscardsCollectedAges(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	c, m, scope := newTestTask(t, ctrl)
	m.store.EXPECT().GetOpenIssueStore().Return(m.openIssues)
	m.store.EXPECT().GetIssueSummaryStore().Return(m.summaries)

	var summaries []entity.IssueSummary
	for i := 0; i < _issuePageSize; i++ {
		summaries = append(summaries, openIssueSummary("buildtest", fmt.Sprintf("unit/%03d", i), time.Hour))
	}
	expectIssuePage(m, storage.OpenIssueRange{Limit: _issuePageSize}, summaries)
	m.openIssues.EXPECT().List(gomock.Any(), storage.OpenIssueRange{
		Limit: _issuePageSize, After: storage.OpenIssueCursor{TaskID: "buildtest", UnitID: "unit/199"},
	}).Return(nil, assert.AnError)

	require.ErrorIs(t, c.observeIssues(context.Background(), _testQueue, m.store), assert.AnError)
	assert.Empty(t, scope.Snapshot().Gauges())
}

func TestObserveIssues_TimestampStaysFixedWhileAgeBucketsAdvance(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	c, m, scope := newTestTask(t, ctrl)
	m.store.EXPECT().GetOpenIssueStore().Return(m.openIssues).Times(2)
	m.store.EXPECT().GetIssueSummaryStore().Return(m.summaries).Times(2)
	summary := openIssueSummary("buildtest", "unit", time.Minute-time.Second)
	for i := 0; i < 2; i++ {
		expectIssuePage(m, storage.OpenIssueRange{Limit: _issuePageSize}, []entity.IssueSummary{summary})
		c.now = func() time.Time { return time.UnixMilli(_testNowMs).Add(time.Duration(i) * 2 * time.Second) }
		require.NoError(t, c.observeIssues(context.Background(), _testQueue, m.store))
		assertIssueGauge(t, scope.Snapshot(), "oldest_open_issue_timestamp_seconds", float64(summary.ChangedAtMs)/1000, nil)
		assertIssueGauge(t, scope.Snapshot(), "open_issues_by_age", float64(1-i), map[string]string{"age_bucket": "0s_to_1m0s"})
		assertIssueGauge(t, scope.Snapshot(), "open_issues_by_age", float64(i), map[string]string{"age_bucket": "1m0s_to_5m0s"})
	}
}

func TestObserveIssues_FutureTimestamp(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	c, m, scope := newTestTask(t, ctrl)
	m.store.EXPECT().GetOpenIssueStore().Return(m.openIssues)
	m.store.EXPECT().GetIssueSummaryStore().Return(m.summaries)
	expectIssuePage(m, storage.OpenIssueRange{Limit: _issuePageSize},
		[]entity.IssueSummary{openIssueSummary("buildtest", "unit", -time.Minute)})

	require.NoError(t, c.observeIssues(context.Background(), _testQueue, m.store))

	assertIssueGauge(t, scope.Snapshot(), "open_issues", 1, nil)
	assertIssueGauge(t, scope.Snapshot(), "oldest_open_issue_timestamp_seconds", float64(_testNowMs+time.Minute.Milliseconds())/1000, nil)
	assertIssueGauge(t, scope.Snapshot(), "open_issues_by_age", 1, map[string]string{"age_bucket": "0s_to_1m0s"})
	assertCounter(t, scope.Snapshot(), "issue_timestamp_future")
}

func TestObserveIssues_DoesNotPublishPartialSnapshot(t *testing.T) {
	t.Parallel()

	for _, test := range []struct {
		name string
		fail func(context.CancelFunc, taskMocks)
	}{
		{
			name: "page read fails",
			fail: func(_ context.CancelFunc, m taskMocks) {
				m.openIssues.EXPECT().List(gomock.Any(), gomock.Any()).Return(nil, assert.AnError)
			},
		},
		{
			name: "summary read fails",
			fail: func(_ context.CancelFunc, m taskMocks) {
				m.openIssues.EXPECT().List(gomock.Any(), gomock.Any()).Return(
					[]entity.OpenIssue{{TaskID: "buildtest", UnitID: "unit"}}, nil)
				m.summaries.EXPECT().Get(gomock.Any(), "buildtest", "unit").Return(entity.IssueSummary{}, assert.AnError)
			},
		},
		{
			name: "summary is missing",
			fail: func(_ context.CancelFunc, m taskMocks) {
				m.openIssues.EXPECT().List(gomock.Any(), gomock.Any()).Return(
					[]entity.OpenIssue{{TaskID: "buildtest", UnitID: "unit"}}, nil)
				m.summaries.EXPECT().Get(gomock.Any(), "buildtest", "unit").Return(entity.IssueSummary{}, storage.ErrNotFound)
			},
		},
		{
			name: "summary identity disagrees",
			fail: func(_ context.CancelFunc, m taskMocks) {
				m.openIssues.EXPECT().List(gomock.Any(), gomock.Any()).Return(
					[]entity.OpenIssue{{TaskID: "buildtest", UnitID: "unit"}}, nil)
				m.summaries.EXPECT().Get(gomock.Any(), "buildtest", "unit").
					Return(openIssueSummary("other", "unit", time.Hour), nil)
			},
		},
		{
			name: "summary has no timestamp",
			fail: func(_ context.CancelFunc, m taskMocks) {
				m.openIssues.EXPECT().List(gomock.Any(), gomock.Any()).Return(
					[]entity.OpenIssue{{TaskID: "buildtest", UnitID: "unit"}}, nil)
				summary := openIssueSummary("buildtest", "unit", time.Hour)
				summary.ChangedAtMs = 0
				m.summaries.EXPECT().Get(gomock.Any(), "buildtest", "unit").Return(summary, nil)
			},
		},
		{
			name: "deadline exceeded",
			fail: func(_ context.CancelFunc, m taskMocks) {
				m.openIssues.EXPECT().List(gomock.Any(), gomock.Any()).Return(nil, context.DeadlineExceeded)
			},
		},
		{
			name: "canceled after final page",
			fail: func(cancel context.CancelFunc, m taskMocks) {
				m.openIssues.EXPECT().List(gomock.Any(), gomock.Any()).
					DoAndReturn(func(context.Context, storage.OpenIssueRange) ([]entity.OpenIssue, error) {
						cancel()
						return nil, nil
					})
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			ctrl := gomock.NewController(t)
			c, m, scope := newTestTask(t, ctrl)
			m.store.EXPECT().GetOpenIssueStore().Return(m.openIssues).Times(2)
			m.store.EXPECT().GetIssueSummaryStore().Return(m.summaries).Times(2)

			expectIssuePage(m, storage.OpenIssueRange{Limit: _issuePageSize},
				[]entity.IssueSummary{openIssueSummary("buildtest", "unit", time.Hour)})
			require.NoError(t, c.observeIssues(context.Background(), _testQueue, m.store))
			before := scope.Snapshot().Gauges()

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			test.fail(cancel, m)
			c.now = func() time.Time { return time.UnixMilli(_testNowMs).Add(time.Hour) }
			require.Error(t, c.observeIssues(ctx, _testQueue, m.store))

			after := scope.Snapshot()
			require.Equal(t, len(before), len(after.Gauges()))
			for key, gauge := range before {
				assert.Equal(t, gauge.Value(), after.Gauges()[key].Value(), key)
			}
		})
	}
}

func TestObserveIssues_AlreadyCanceled(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	c, m, scope := newTestTask(t, ctrl)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	assert.ErrorIs(t, c.observeIssues(ctx, _testQueue, m.store), context.Canceled)
	assert.Empty(t, scope.Snapshot().Gauges())
}

func TestIssueTrackingBacklog(t *testing.T) {
	ctrl := gomock.NewController(t)
	c, m, scope := newTestTask(t, ctrl)
	m.store.EXPECT().GetOpenIssueStore().Return(m.openIssues).AnyTimes()
	m.store.EXPECT().GetIssueSummaryStore().Return(m.summaries).AnyTimes()
	request := entity.Request{ID: "10", Queue: _testQueue, State: entity.RequestStateFailed, TerminalBuildID: "b"}
	completion := requestlog.NewRequestEventLog(request, entity.RequestEventBuildAnalysisCompleted, "b", nil)
	completion.TimestampMs = _testNowMs - time.Hour.Milliseconds()
	m.listActive.Return([]string{"10"}, nil)
	m.requests.EXPECT().Get(gomock.Any(), "10").Return(request, nil)
	m.logs.EXPECT().Get(gomock.Any(), "10", completion.ID).Return(completion, nil)
	expectIssuePage(m, storage.OpenIssueRange{Limit: _issuePageSize}, nil)
	require.NoError(t, c.observeIssues(context.Background(), _testQueue, m.store))
	assertIssueGauge(t, scope.Snapshot(), "oldest_pending_tracking_timestamp_seconds", float64(completion.TimestampMs)/1000, nil)

	m.listActive.Return(nil, nil)
	expectIssuePage(m, storage.OpenIssueRange{Limit: _issuePageSize}, nil)
	require.NoError(t, c.observeIssues(context.Background(), _testQueue, m.store))
	assertIssueGauge(t, scope.Snapshot(), "oldest_pending_tracking_timestamp_seconds", 0, nil)

	before := scope.Snapshot().Gauges()
	m.listActive.Return(nil, assert.AnError)
	c.now = func() time.Time { return time.UnixMilli(_testNowMs).Add(time.Hour) }
	require.ErrorIs(t, c.observeIssues(context.Background(), _testQueue, m.store), assert.AnError)
	for key, gauge := range before {
		assert.Equal(t, gauge.Value(), scope.Snapshot().Gauges()[key].Value(), key)
	}
}

func assertCounter(t *testing.T, snapshot tally.Snapshot, name string) {
	t.Helper()
	counter, ok := snapshot.Counters()[_counterPrefix+name+_queueTagSuffix]
	require.True(t, ok)
	assert.EqualValues(t, 1, counter.Value())
}
