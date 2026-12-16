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
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/uber-go/tally"
	"github.com/uber/submitqueue/stovepipe/entity"
	"github.com/uber/submitqueue/stovepipe/extension/storage"
)

// testMetrics returns a test metrics scope for use in tests.
func testMetrics() tally.Scope {
	return tally.NoopScope
}

func TestNewStorage(t *testing.T) {
	db, _, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()

	s, err := NewStorage(db, testMetrics())
	require.NoError(t, err)

	bound, err := s.For("monorepo/main")
	require.NoError(t, err)
	assert.NotNil(t, bound.GetRequestStore())
	assert.NotNil(t, bound.GetRequestURIStore())
	assert.NotNil(t, bound.GetRequestLogStore())
	assert.NotNil(t, bound.GetRequestSummaryStore())
	assert.NotNil(t, bound.GetQueueStore())
	assert.NotNil(t, bound.GetBuildStore())
	assert.NotNil(t, bound.GetBuildIssueStore())
	assert.NotNil(t, bound.GetIssueStateStore())
	assert.NotNil(t, bound.GetIssueLogStore())
	assert.NotNil(t, bound.GetIssueLogByAcceptanceStore())
	assert.NotNil(t, bound.GetIssueSummaryStore())
	assert.NotNil(t, bound.GetOpenIssueStore())
	assert.NotNil(t, bound.GetProjectLogStore())
	assert.NotNil(t, bound.GetProjectSummaryStore())
	assert.NotNil(t, bound.GetProjectTrackingStore())
	assert.NotNil(t, bound.GetBrokenProjectStore())
	assert.NotNil(t, bound.GetIssueTrackingStore())

	_, err = s.For("")
	assert.Error(t, err, "resolving an empty queue name must fail")
}

func TestMysqlStorage_Close(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)

	mock.ExpectClose()

	s, err := NewStorage(db, testMetrics())
	require.NoError(t, err)

	require.NoError(t, s.Close())
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestStorageForQueueMetrics(t *testing.T) {
	tests := []struct {
		name string
		op   string
		read func(storage.Storage, string) error
	}{
		{
			name: "request_store",
			op:   "get",
			read: func(bound storage.Storage, _ string) error {
				_, err := bound.GetRequestStore().Get(context.Background(), "request-id")
				return err
			},
		},
		{
			name: "request_uri_store",
			op:   "get_id_by_uri",
			read: func(bound storage.Storage, _ string) error {
				_, err := bound.GetRequestURIStore().GetIDByURI(context.Background(), "change-uri")
				return err
			},
		},
		{
			name: "request_log_store",
			op:   "get",
			read: func(bound storage.Storage, _ string) error {
				_, err := bound.GetRequestLogStore().Get(context.Background(), "request-id", "log-id")
				return err
			},
		},
		{
			name: "request_summary_store",
			op:   "get",
			read: func(bound storage.Storage, _ string) error {
				_, err := bound.GetRequestSummaryStore().Get(context.Background(), "request-id")
				return err
			},
		},
		{
			name: "project_log_store",
			op:   "get",
			read: func(bound storage.Storage, _ string) error {
				_, err := bound.GetProjectLogStore().Get(context.Background(), "service", "1")
				return err
			},
		},
		{
			name: "issue_summary_store",
			op:   "get",
			read: func(bound storage.Storage, _ string) error {
				_, err := bound.GetIssueSummaryStore().Get(context.Background(), "task", "unit")
				return err
			},
		},
		{
			name: "open_issue_store",
			op:   "get",
			read: func(bound storage.Storage, _ string) error {
				_, err := bound.GetOpenIssueStore().Get(context.Background(), "task", "unit")
				return err
			},
		},
		{
			name: "project_log_by_acceptance_store", op: "list",
			read: func(bound storage.Storage, _ string) error {
				_, err := bound.GetProjectLogByAcceptanceStore().List(context.Background(), storage.RequestAcceptanceRange{AcceptedBeforeMs: 1, Limit: 1})
				return err
			},
		},
		{
			name: "request_acceptance_store",
			op:   "list",
			read: func(bound storage.Storage, _ string) error {
				_, err := bound.GetRequestAcceptanceStore().List(context.Background(), storage.RequestAcceptanceRange{AcceptedBeforeMs: 1, Limit: 1})
				return err
			},
		},
		{
			name: "queue_store",
			op:   "get",
			read: func(bound storage.Storage, queue string) error {
				_, err := bound.GetQueueStore().Get(context.Background(), queue)
				return err
			},
		},
		{
			name: "build_store",
			op:   "get",
			read: func(bound storage.Storage, _ string) error {
				_, err := bound.GetBuildStore().Get(context.Background(), "build-id")
				return err
			},
		},
		{
			name: "build_issue_store",
			op:   "get",
			read: func(bound storage.Storage, _ string) error {
				_, err := bound.GetBuildIssueStore().Get(context.Background(), "build-id", "task", "unit")
				return err
			},
		},
		{
			name: "issue_state_store",
			op:   "get",
			read: func(bound storage.Storage, _ string) error {
				_, err := bound.GetIssueStateStore().Get(context.Background(), "task-id", "unit-id")
				return err
			},
		},
		{
			name: "issue_log_store",
			op:   "get",
			read: func(bound storage.Storage, _ string) error {
				_, err := bound.GetIssueLogStore().Get(context.Background(), "task", "unit", "build-id", entity.IssueEventOpened)
				return err
			},
		},
		{
			name: "issue_tracking_store",
			op:   "get",
			read: func(bound storage.Storage, _ string) error {
				_, err := bound.GetIssueTrackingStore().Get(context.Background())
				return err
			},
		},
		{
			name: "validation_fact_store",
			op:   "get",
			read: func(bound storage.Storage, _ string) error {
				_, err := bound.GetValidationFactStore().Get(context.Background(), "change-uri", "project")
				return err
			},
		},
		{
			name: "project_fact_by_degree_store",
			op:   "list",
			read: func(bound storage.Storage, _ string) error {
				_, err := bound.GetProjectFactByDegreeStore().List(context.Background(), "change-uri", entity.ProjectFactByDegree{}, 1)
				return err
			},
		},
		{
			name: "request_projects_by_issue_store",
			op:   "list",
			read: func(bound storage.Storage, _ string) error {
				_, err := bound.GetRequestProjectsByIssueStore().List(context.Background(), "1", entity.ProjectIssueAttribution{}, 1)
				return err
			},
		},
		{
			name: "request_issues_by_project_store",
			op:   "list",
			read: func(bound storage.Storage, _ string) error {
				_, err := bound.GetRequestIssuesByProjectStore().List(context.Background(), "1", "service", entity.ProjectIssueAttribution{}, 1)
				return err
			},
		},
		{
			name: "project_summary_store",
			op:   "get",
			read: func(bound storage.Storage, _ string) error {
				_, err := bound.GetProjectSummaryStore().Get(context.Background(), "service")
				return err
			},
		},
		{
			name: "project_tracking_store",
			op:   "get",
			read: func(bound storage.Storage, _ string) error {
				_, err := bound.GetProjectTrackingStore().Get(context.Background())
				return err
			},
		},
		{
			name: "broken_project_store",
			op:   "list",
			read: func(bound storage.Storage, _ string) error {
				_, err := bound.GetBrokenProjectStore().List(context.Background(), storage.BrokenProjectRange{Limit: 1})
				return err
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()

			scope := tally.NewTestScope("storage", map[string]string{"component": "test"})
			s, err := NewStorage(db, scope)
			require.NoError(t, err)
			dbErr := errors.New("database unavailable")
			for _, queue := range []string{"queue-a", "queue-b", "queue-a"} {
				bound, err := s.For(queue)
				require.NoError(t, err)
				mock.ExpectQuery("SELECT").WillReturnError(dbErr)
				require.ErrorIs(t, tt.read(bound, queue), dbErr)
			}

			scope.Counter("unbound").Inc(1)
			snapshot := scope.Snapshot()
			require.Len(t, snapshot.Counters(), 3)
			require.Contains(t, snapshot.Counters(), "storage.unbound+component=test")
			require.Len(t, snapshot.Histograms(), 2)
			for queue, count := range map[string]int64{"queue-a": 2, "queue-b": 1} {
				metric := "storage." + tt.name + "." + tt.op
				start := metric + ".start+component=test,queue=" + queue
				counter, ok := snapshot.Counters()[start]
				require.True(t, ok, "missing metric %s", start)
				assert.Equal(t, count, counter.Value())
				finish := metric + ".finish+component=test,queue=" + queue + ",result=error"
				histogram, ok := snapshot.Histograms()[finish]
				require.True(t, ok, "missing metric %s", finish)
				var samples int64
				for _, value := range histogram.Durations() {
					samples += value
				}
				assert.Equal(t, count, samples)
			}
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestStorageForQueueMetricsOutcomes(t *testing.T) {
	for _, tt := range []struct {
		result string
		err    error
	}{
		{result: "success"},
		{result: "error", err: errors.New("database unavailable")},
		{result: "cancel", err: context.Canceled},
	} {
		t.Run(tt.result, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			scope := tally.NewTestScope("storage", nil)
			s, err := NewStorage(db, scope)
			require.NoError(t, err)
			bound, err := s.For("queue-a")
			require.NoError(t, err)
			expectation := mock.ExpectExec("INSERT INTO request_uri").WithArgs("queue-a", "change-uri", "request-id", requestURIInitialVersion)
			if tt.err != nil {
				expectation.WillReturnError(tt.err)
			} else {
				expectation.WillReturnResult(sqlmock.NewResult(1, 1))
			}
			err = bound.GetRequestURIStore().Create(context.Background(), "change-uri", "request-id")
			if tt.err != nil {
				require.ErrorIs(t, err, tt.err)
			} else {
				require.NoError(t, err)
			}
			snapshot := scope.Snapshot()
			require.Contains(t, snapshot.Counters(), "storage.request_uri_store.create.start+queue=queue-a")
			require.Contains(t, snapshot.Histograms(), "storage.request_uri_store.create.finish+queue=queue-a,result="+tt.result)
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}
