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

package brokenprojectmetrics

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/uber-go/tally"
	"github.com/uber/submitqueue/stovepipe/core/queueconfig"
	"github.com/uber/submitqueue/stovepipe/core/requestlog"
	"github.com/uber/submitqueue/stovepipe/entity"
	configmock "github.com/uber/submitqueue/stovepipe/extension/queueconfig/mock"
	"github.com/uber/submitqueue/stovepipe/extension/storage"
	storagemock "github.com/uber/submitqueue/stovepipe/extension/storage/mock"
	"go.uber.org/mock/gomock"
)

const (
	_testQueue          = "example-queue"
	_testNowMs    int64 = 1_700_000_000_123
	_metricPrefix       = "stovepipe.brokenprojectmetrics."
)

type fixture struct {
	task       *task
	scope      tally.TestScope
	config     queueconfig.QueueConfig
	readConfig *gomock.Call
	resolve    *gomock.Call
	broken     *storagemock.MockBrokenProjectStore
	summaries  *storagemock.MockProjectSummaryStore
	requests   *storagemock.MockRequestStore
	logs       *storagemock.MockRequestLogStore
	listActive *gomock.Call
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	ctrl := gomock.NewController(t)
	factory := storagemock.NewMockFactory(ctrl)
	store := storagemock.NewMockStorage(ctrl)
	configs := configmock.NewMockStore(ctrl)
	f := &fixture{
		scope:     tally.NewTestScope("stovepipe", nil),
		broken:    storagemock.NewMockBrokenProjectStore(ctrl),
		summaries: storagemock.NewMockProjectSummaryStore(ctrl),
	}
	active := storagemock.NewMockActiveRequestStore(ctrl)
	f.requests = storagemock.NewMockRequestStore(ctrl)
	f.logs = storagemock.NewMockRequestLogStore(ctrl)
	checkpoint := storagemock.NewMockProjectTrackingStore(ctrl)
	store.EXPECT().GetActiveRequestStore().Return(active).AnyTimes()
	store.EXPECT().GetRequestStore().Return(f.requests).AnyTimes()
	store.EXPECT().GetRequestLogStore().Return(f.logs).AnyTimes()
	store.EXPECT().GetProjectTrackingStore().Return(checkpoint).AnyTimes()
	checkpoint.EXPECT().Get(gomock.Any()).Return(entity.ProjectTrackingState{}, storage.ErrNotFound).AnyTimes()
	f.listActive = active.EXPECT().List(gomock.Any(), gomock.Any(), gomock.Any()).Return(nil, nil).AnyTimes()
	f.config = queueconfig.QueueConfig{Stages: queueconfig.DefaultStages()}
	f.config.Stages.ProjectAnalysis.Enabled = true
	f.readConfig = configs.EXPECT().Get(gomock.Any(), _testQueue).Return(f.config, nil).AnyTimes()
	f.task = NewTask(f.scope, factory, configs).(*task)
	f.task.now = func() time.Time { return time.UnixMilli(_testNowMs) }
	f.resolve = factory.EXPECT().For(storage.Config{QueueName: _testQueue}).Return(store, nil).AnyTimes()
	store.EXPECT().GetBrokenProjectStore().Return(f.broken).AnyTimes()
	store.EXPECT().GetProjectSummaryStore().Return(f.summaries).AnyTimes()
	return f
}

func brokenSummary(project string, age time.Duration) entity.ProjectSummary {
	openedAt := time.UnixMilli(_testNowMs).Add(-age).UnixMilli()
	return entity.ProjectSummary{
		Project: project, RequestID: "20", Degree: 0.5, Version: 1,
		FirstBrokenRequestID: "10", BrokenSinceMs: openedAt, ChangedAtMs: openedAt,
	}
}

func expectProjectPage(f *fixture, after string, summaries []entity.ProjectSummary) {
	entries := make([]entity.BrokenProject, 0, len(summaries))
	for _, summary := range summaries {
		entries = append(entries, entity.BrokenProject{Project: summary.Project, FirstBrokenRequestID: summary.FirstBrokenRequestID})
		f.summaries.EXPECT().Get(gomock.Any(), summary.Project).Return(summary, nil)
	}
	f.broken.EXPECT().List(gomock.Any(), storage.BrokenProjectRange{AfterProject: after, Limit: _projectPageSize}).Return(entries, nil)
}

func assertGauge(t *testing.T, snapshot tally.Snapshot, name string, want float64, bucket string) {
	t.Helper()
	tags := map[string]string{"queue": _testQueue}
	if bucket != "" {
		tags["age_bucket"] = bucket
	}
	matches := 0
	for _, gauge := range snapshot.Gauges() {
		if gauge.Name() == _metricPrefix+name && assert.ObjectsAreEqual(tags, gauge.Tags()) {
			assert.Equal(t, want, gauge.Value(), "%s %v", name, tags)
			matches++
		}
	}
	require.Equal(t, 1, matches, "missing gauge %s %v", name, tags)
}

func TestBrokenProjectAgeDistribution(t *testing.T) {
	f := newFixture(t)
	ages := []time.Duration{0}
	for _, boundary := range _brokenProjectAgeBuckets {
		ages = append(ages, boundary-time.Millisecond, boundary)
	}
	ages = append(ages, 60*24*time.Hour)
	summaries := make([]entity.ProjectSummary, 0, len(ages))
	for i, age := range ages {
		summaries = append(summaries, brokenSummary(fmt.Sprintf("p/%03d", i), age))
	}
	expectProjectPage(f, "", summaries)
	require.NoError(t, f.task.Observe(context.Background(), _testQueue))
	snapshot := f.scope.Snapshot()
	require.Len(t, snapshot.Gauges(), len(_brokenProjectAgeBuckets)+6)
	assertGauge(t, snapshot, "project_analysis_enabled", 1, "")
	assertGauge(t, snapshot, "broken_projects", float64(len(ages)), "")
	assertGauge(t, snapshot, "oldest_broken_project_timestamp_seconds", float64(_testNowMs-(60*24*time.Hour).Milliseconds())/1000, "")
	assertGauge(t, snapshot, "project_snapshot_timestamp_seconds", float64(_testNowMs)/1000, "")
	lower := time.Duration(0)
	for _, upper := range _brokenProjectAgeBuckets {
		assertGauge(t, snapshot, "broken_projects_by_age", 2, lower.String()+"_to_"+upper.String())
		lower = upper
	}
	assertGauge(t, snapshot, "broken_projects_by_age", 2, lower.String()+"_plus")
}

func TestBreakageTimestampStaysFixedWhileAgeBucketsAdvance(t *testing.T) {
	f := newFixture(t)
	summary := brokenSummary("p", time.Minute-time.Second)
	summary.ChangedAtMs = _testNowMs - 1000
	for i := range 2 {
		expectProjectPage(f, "", []entity.ProjectSummary{summary})
		f.task.now = func() time.Time { return time.UnixMilli(_testNowMs).Add(time.Duration(i) * 2 * time.Second) }
		require.NoError(t, f.task.Observe(context.Background(), _testQueue))
		assertGauge(t, f.scope.Snapshot(), "oldest_broken_project_timestamp_seconds", float64(summary.BrokenSinceMs)/1000, "")
		assertGauge(t, f.scope.Snapshot(), "broken_projects_by_age", float64(1-i), "0s_to_1m0s")
		assertGauge(t, f.scope.Snapshot(), "broken_projects_by_age", float64(i), "1m0s_to_5m0s")
	}
}

func TestScanContinuesPastStaleEntries(t *testing.T) {
	f := newFixture(t)
	var entries []entity.BrokenProject
	for i := range _projectPageSize {
		project := fmt.Sprintf("p/%03d", i)
		entries = append(entries, entity.BrokenProject{Project: project, FirstBrokenRequestID: "9"})
		summary := brokenSummary(project, time.Hour)
		if i%2 == 0 {
			summary.Degree, summary.FirstBrokenRequestID, summary.BrokenSinceMs = 0, "", 0
		}
		f.summaries.EXPECT().Get(gomock.Any(), project).Return(summary, nil)
	}
	f.broken.EXPECT().List(gomock.Any(), storage.BrokenProjectRange{Limit: _projectPageSize}).Return(entries, nil)
	expectProjectPage(f, "p/199", []entity.ProjectSummary{brokenSummary("p/200", 5*time.Minute)})
	require.NoError(t, f.task.Observe(context.Background(), _testQueue))
	assertGauge(t, f.scope.Snapshot(), "broken_projects", 1, "")
	assertGauge(t, f.scope.Snapshot(), "oldest_broken_project_timestamp_seconds", float64(_testNowMs-(5*time.Minute).Milliseconds())/1000, "")
}

func TestEmptySnapshotClearsPreviousGauges(t *testing.T) {
	f := newFixture(t)
	expectProjectPage(f, "", []entity.ProjectSummary{brokenSummary("p", time.Hour)})
	require.NoError(t, f.task.Observe(context.Background(), _testQueue))
	f.broken.EXPECT().List(gomock.Any(), storage.BrokenProjectRange{Limit: _projectPageSize}).Return(nil, nil)
	f.task.now = func() time.Time { return time.UnixMilli(_testNowMs).Add(time.Minute) }
	require.NoError(t, f.task.Observe(context.Background(), _testQueue))
	for _, gauge := range f.scope.Snapshot().Gauges() {
		if gauge.Name() != _metricPrefix+"project_snapshot_timestamp_seconds" &&
			gauge.Name() != _metricPrefix+"project_analysis_enabled" {
			assert.Zero(t, gauge.Value(), gauge.Name())
		}
	}
	assertGauge(t, f.scope.Snapshot(), "project_analysis_enabled", 1, "")
	assertGauge(t, f.scope.Snapshot(), "project_snapshot_timestamp_seconds", float64(_testNowMs)/1000+60, "")
}

func TestDisabledAnalysisSkipsProjectCollection(t *testing.T) {
	for _, previousSnapshot := range []bool{false, true} {
		t.Run(fmt.Sprintf("previous snapshot=%t", previousSnapshot), func(t *testing.T) {
			f := newFixture(t)
			if previousSnapshot {
				expectProjectPage(f, "", []entity.ProjectSummary{brokenSummary("p", time.Hour)})
				require.NoError(t, f.task.Observe(context.Background(), _testQueue))
				f.resolve.Times(1)
			} else {
				f.resolve.Times(0)
			}
			before := f.scope.Snapshot().Gauges()

			f.config.Stages.ProjectAnalysis.Enabled = false
			f.readConfig.Return(f.config, nil)
			f.task.now = func() time.Time { return time.UnixMilli(_testNowMs).Add(time.Minute) }
			require.NoError(t, f.task.Observe(context.Background(), _testQueue))

			after := f.scope.Snapshot()
			assertGauge(t, after, "project_analysis_enabled", 0, "")
			assertGauge(t, after, "project_snapshot_timestamp_seconds", float64(_testNowMs)/1000+60, "")
			if !previousSnapshot {
				require.Len(t, after.Gauges(), 2)
			}
			for key, gauge := range before {
				if gauge.Name() != _metricPrefix+"project_snapshot_timestamp_seconds" &&
					gauge.Name() != _metricPrefix+"project_analysis_enabled" {
					assert.Equal(t, gauge.Value(), after.Gauges()[key].Value(), key)
				}
			}
		})
	}
}

func TestCollectionResumesWhenAnalysisIsEnabled(t *testing.T) {
	f := newFixture(t)
	f.config.Stages.ProjectAnalysis.Enabled = false
	f.readConfig.Return(f.config, nil)
	require.NoError(t, f.task.Observe(context.Background(), _testQueue))

	f.config.Stages.ProjectAnalysis.Enabled = true
	f.readConfig.Return(f.config, nil)
	f.task.now = func() time.Time { return time.UnixMilli(_testNowMs).Add(time.Minute) }
	f.broken.EXPECT().List(gomock.Any(), gomock.Any()).Return(nil, assert.AnError)
	require.Error(t, f.task.Observe(context.Background(), _testQueue))
	require.Len(t, f.scope.Snapshot().Gauges(), 2)
	assertGauge(t, f.scope.Snapshot(), "project_analysis_enabled", 0, "")
	assertGauge(t, f.scope.Snapshot(), "project_snapshot_timestamp_seconds", float64(_testNowMs)/1000, "")

	expectProjectPage(f, "", []entity.ProjectSummary{brokenSummary("p", time.Hour)})
	require.NoError(t, f.task.Observe(context.Background(), _testQueue))

	assertGauge(t, f.scope.Snapshot(), "project_analysis_enabled", 1, "")
	assertGauge(t, f.scope.Snapshot(), "broken_projects", 1, "")
	assertGauge(t, f.scope.Snapshot(), "project_snapshot_timestamp_seconds", float64(_testNowMs)/1000+60, "")
}

func TestFutureBreakageTimestampIsPreserved(t *testing.T) {
	f := newFixture(t)
	expectProjectPage(f, "", []entity.ProjectSummary{brokenSummary("p", -time.Minute)})
	require.NoError(t, f.task.Observe(context.Background(), _testQueue))
	assertGauge(t, f.scope.Snapshot(), "broken_projects", 1, "")
	assertGauge(t, f.scope.Snapshot(), "oldest_broken_project_timestamp_seconds", float64(_testNowMs+time.Minute.Milliseconds())/1000, "")
	assertGauge(t, f.scope.Snapshot(), "broken_projects_by_age", 1, "0s_to_1m0s")
	counter, ok := f.scope.Snapshot().Counters()[_metricPrefix+"project_timestamp_future+queue="+_testQueue]
	require.True(t, ok)
	assert.EqualValues(t, 1, counter.Value())
}

func TestUnsuccessfulScanKeepsPreviousSnapshot(t *testing.T) {
	for _, scenario := range []string{"configuration unavailable", "storage unavailable", "list fails", "later page fails", "summary fails", "summary missing", "wrong project", "missing broken timestamp", "canceled before scan", "canceled after configuration", "canceled after final page"} {
		t.Run(scenario, func(t *testing.T) {
			f := newFixture(t)
			expectProjectPage(f, "", []entity.ProjectSummary{brokenSummary("p", time.Hour)})
			require.NoError(t, f.task.Observe(context.Background(), _testQueue))
			before := f.scope.Snapshot().Gauges()
			f.task.now = func() time.Time { return time.UnixMilli(_testNowMs).Add(time.Hour) }
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			switch scenario {
			case "configuration unavailable":
				f.readConfig.Return(queueconfig.QueueConfig{}, assert.AnError)
			case "storage unavailable":
				f.resolve.Return(nil, assert.AnError)
			case "list fails":
				f.broken.EXPECT().List(gomock.Any(), gomock.Any()).Return(nil, assert.AnError)
			case "later page fails":
				var summaries []entity.ProjectSummary
				for i := range _projectPageSize {
					summaries = append(summaries, brokenSummary(fmt.Sprintf("p/%03d", i), time.Hour))
				}
				expectProjectPage(f, "", summaries)
				f.broken.EXPECT().List(gomock.Any(), storage.BrokenProjectRange{AfterProject: "p/199", Limit: _projectPageSize}).Return(nil, assert.AnError)
			case "summary fails", "summary missing", "wrong project", "missing broken timestamp":
				f.broken.EXPECT().List(gomock.Any(), gomock.Any()).Return([]entity.BrokenProject{{Project: "p", FirstBrokenRequestID: "10"}}, nil)
				summary := brokenSummary("p", time.Hour)
				var err error
				switch scenario {
				case "summary fails":
					err = assert.AnError
				case "summary missing":
					err = storage.ErrNotFound
				case "wrong project":
					summary.Project = "other"
				case "missing broken timestamp":
					summary.BrokenSinceMs = 0
				}
				f.summaries.EXPECT().Get(gomock.Any(), "p").Return(summary, err)
			case "canceled before scan":
				cancel()
			case "canceled after configuration":
				f.config.Stages.ProjectAnalysis.Enabled = false
				f.readConfig.DoAndReturn(func(context.Context, string) (queueconfig.QueueConfig, error) {
					cancel()
					return f.config, nil
				})
			case "canceled after final page":
				f.broken.EXPECT().List(gomock.Any(), gomock.Any()).DoAndReturn(func(context.Context, storage.BrokenProjectRange) ([]entity.BrokenProject, error) {
					cancel()
					return nil, nil
				})
			}
			require.Error(t, f.task.Observe(ctx, _testQueue))
			after := f.scope.Snapshot().Gauges()
			require.Len(t, after, len(before))
			for key, gauge := range before {
				assert.Equal(t, gauge.Value(), after[key].Value(), key)
			}
		})
	}
}

func TestFailedInitialObservationDoesNotReportSuccess(t *testing.T) {
	for _, configurationFails := range []bool{false, true} {
		t.Run(fmt.Sprintf("configuration fails=%t", configurationFails), func(t *testing.T) {
			f := newFixture(t)
			if configurationFails {
				f.readConfig.Return(queueconfig.QueueConfig{}, assert.AnError)
				f.resolve.Times(0)
			} else {
				f.resolve.Return(nil, assert.AnError)
			}
			require.Error(t, f.task.Observe(context.Background(), _testQueue))
			require.Empty(t, f.scope.Snapshot().Gauges())
		})
	}
}

func TestUnnamedQueueIsRejected(t *testing.T) {
	f := newFixture(t)
	require.Error(t, f.task.Observe(context.Background(), ""))
	require.Empty(t, f.scope.Snapshot().Gauges())
}

func TestProjectTrackingBacklog(t *testing.T) {
	f := newFixture(t)
	request := entity.Request{ID: "10", Queue: _testQueue, State: entity.RequestStateFailed, TerminalBuildID: "b"}
	completion := requestlog.NewRequestEventLog(request, entity.RequestEventProjectAnalysisCompleted, "b", nil)
	completion.TimestampMs = _testNowMs - time.Hour.Milliseconds()
	f.listActive.Return([]string{"10"}, nil)
	f.requests.EXPECT().Get(gomock.Any(), "10").Return(request, nil)
	f.logs.EXPECT().Get(gomock.Any(), "10", completion.ID).Return(completion, nil)
	expectProjectPage(f, "", nil)
	require.NoError(t, f.task.Observe(context.Background(), _testQueue))
	assertGauge(t, f.scope.Snapshot(), "oldest_pending_tracking_timestamp_seconds", float64(completion.TimestampMs)/1000, "")

	f.listActive.Return(nil, nil)
	expectProjectPage(f, "", nil)
	require.NoError(t, f.task.Observe(context.Background(), _testQueue))
	assertGauge(t, f.scope.Snapshot(), "oldest_pending_tracking_timestamp_seconds", 0, "")

	before := f.scope.Snapshot().Gauges()
	f.listActive.Return(nil, assert.AnError)
	f.task.now = func() time.Time { return time.UnixMilli(_testNowMs).Add(time.Hour) }
	require.ErrorIs(t, f.task.Observe(context.Background(), _testQueue), assert.AnError)
	for key, gauge := range before {
		assert.Equal(t, gauge.Value(), f.scope.Snapshot().Gauges()[key].Value(), key)
	}
}
