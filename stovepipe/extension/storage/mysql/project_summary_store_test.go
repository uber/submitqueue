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

package mysql

import (
	"context"
	"database/sql"
	"strings"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	drivermysql "github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/uber/submitqueue/stovepipe/entity"
	"github.com/uber/submitqueue/stovepipe/extension/storage"
)

const (
	insertProjectSummarySQL = `INSERT INTO project_summary (queue, project, degree, request_id, changed_at_ms, first_broken_request_id, broken_since_ms, version) VALUES (?, ?, ?, ?, ?, ?, ?, ?)`
	getProjectSummarySQL    = `SELECT project, degree, request_id, changed_at_ms, first_broken_request_id, broken_since_ms, version FROM project_summary WHERE queue = ? AND project = ?`
	updateProjectSummarySQL = `UPDATE project_summary SET degree = ?, request_id = ?, changed_at_ms = ?, first_broken_request_id = ?, broken_since_ms = ?, version = ? WHERE queue = ? AND project = ? AND version = ?`
)

func newProjectSummaryTestStore(t *testing.T) (sqlmock.Sqlmock, storage.ProjectSummaryStore) {
	t.Helper()
	db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, mock.ExpectationsWereMet()); _ = db.Close() })
	return mock, NewProjectSummaryStore(db, testMetrics(), "queue/main")
}

func TestProjectSummaryStoreCreate(t *testing.T) {
	for _, tt := range []struct {
		name           string
		dbErr, wantErr error
		green          bool
	}{
		{name: "created"},
		{name: "initial green", green: true},
		{name: "duplicate", dbErr: &drivermysql.MySQLError{Number: mysqlErrDuplicateEntry}, wantErr: storage.ErrAlreadyExists},
		{name: "database error", dbErr: assert.AnError, wantErr: assert.AnError},
	} {
		t.Run(tt.name, func(t *testing.T) {
			mock, store := newProjectSummaryTestStore(t)
			value := entity.ProjectSummary{Project: "service", Degree: entity.DegreePartial, RequestID: int64(2), ChangedAtMs: 1000, FirstBrokenRequestID: int64(1), BrokenSinceMs: 1000, Version: 1}
			if tt.green {
				value.Degree = entity.DegreeGreen
				value.FirstBrokenRequestID = int64(0)
				value.BrokenSinceMs = 0
			}
			expected := mock.ExpectExec(insertProjectSummarySQL).WithArgs("queue/main", value.Project, value.Degree, value.RequestID, value.ChangedAtMs, value.FirstBrokenRequestID, value.BrokenSinceMs, value.Version)
			if tt.dbErr != nil {
				expected.WillReturnError(tt.dbErr)
			} else {
				expected.WillReturnResult(sqlmock.NewResult(0, 1))
			}
			err := store.Create(context.Background(), value)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestProjectSummaryStoreGet(t *testing.T) {
	for _, tt := range []struct {
		name           string
		dbErr, wantErr error
		badRow         bool
	}{
		{name: "found"},
		{"missing", sql.ErrNoRows, storage.ErrNotFound, false},
		{"database error", assert.AnError, assert.AnError, false},
		{name: "invalid row", badRow: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			mock, store := newProjectSummaryTestStore(t)
			value := entity.ProjectSummary{Project: "service", Degree: entity.DegreePartial, RequestID: int64(2), ChangedAtMs: 1000, FirstBrokenRequestID: int64(1), BrokenSinceMs: 1000, Version: 1}
			expected := mock.ExpectQuery(getProjectSummarySQL).WithArgs("queue/main", value.Project)
			if tt.dbErr != nil {
				expected.WillReturnError(tt.dbErr)
			} else if tt.badRow {
				expected.WillReturnRows(sqlmock.NewRows([]string{"invalid"}).AddRow("invalid"))
			} else {
				expected.WillReturnRows(sqlmock.NewRows([]string{"project", "degree", "request_id", "changed_at_ms", "first_broken_request_id", "broken_since_ms", "version"}).AddRow(value.Project, value.Degree, value.RequestID, value.ChangedAtMs, value.FirstBrokenRequestID, value.BrokenSinceMs, value.Version))
			}
			got, err := store.Get(context.Background(), value.Project)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				require.Empty(t, got)
			} else if tt.badRow {
				require.Error(t, err)
				require.Empty(t, got)
			} else {
				require.NoError(t, err)
				require.Equal(t, value, got)
			}
		})
	}
}

func TestProjectSummaryStoreUpdate(t *testing.T) {
	for _, tt := range []struct {
		name           string
		result         sql.Result
		dbErr, wantErr error
	}{
		{name: "caller-selected version", result: sqlmock.NewResult(0, 1)},
		{name: "missing or stale", result: sqlmock.NewResult(0, 0), wantErr: storage.ErrVersionMismatch},
		{name: "database error", dbErr: assert.AnError, wantErr: assert.AnError},
		{name: "row count error", result: sqlmock.NewErrorResult(assert.AnError), wantErr: assert.AnError},
	} {
		t.Run(tt.name, func(t *testing.T) {
			mock, store := newProjectSummaryTestStore(t)
			value := entity.ProjectSummary{Project: "service", Degree: entity.DegreePartial, RequestID: int64(2), ChangedAtMs: 1000, FirstBrokenRequestID: int64(1), BrokenSinceMs: 1000, Version: 1}
			original := value
			expected := mock.ExpectExec(updateProjectSummarySQL).WithArgs(value.Degree, value.RequestID, value.ChangedAtMs, value.FirstBrokenRequestID, value.BrokenSinceMs, 7, "queue/main", value.Project, 1)
			if tt.dbErr != nil {
				expected.WillReturnError(tt.dbErr)
			} else {
				expected.WillReturnResult(tt.result)
			}
			err := store.Update(context.Background(), value, 1, 7)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, original, value)
		})
	}
}

func TestProjectSummaryStoreRejectsInvalidVersions(t *testing.T) {
	for _, versions := range [][2]int32{{0, 2}, {1, 0}, {-1, 2}, {1, -1}} {
		_, store := newProjectSummaryTestStore(t)
		require.Error(t, store.Update(context.Background(), entity.ProjectSummary{Project: "service", Degree: entity.DegreePartial, RequestID: int64(2), ChangedAtMs: 1000, FirstBrokenRequestID: int64(1), BrokenSinceMs: 1000, Version: 1}, versions[0], versions[1]))
	}
}

func TestProjectSummaryStoreRejectsInvalidKeys(t *testing.T) {
	for _, tt := range []struct{ name, queue, project string }{
		{"empty queue", "", "service"}, {"long queue", strings.Repeat("q", 256), "service"}, {"empty project", "queue/main", ""}, {"long project", "queue/main", strings.Repeat("p", 1021)},
	} {
		t.Run(tt.name, func(t *testing.T) {
			_, store := newProjectSummaryTestStore(t)
			store.(*projectSummaryStore).queue = tt.queue
			value := entity.ProjectSummary{Project: tt.project, RequestID: int64(1), ChangedAtMs: 1, Version: 1}
			require.Error(t, store.Create(context.Background(), value))
			_, err := store.Get(context.Background(), tt.project)
			require.Error(t, err)
			require.Error(t, store.Update(context.Background(), value, 1, 2))
		})
	}
}

func TestProjectSummaryStoreList(t *testing.T) {
	for _, after := range []string{"", "a"} {
		t.Run("after="+after, func(t *testing.T) {
			mock, store := newProjectSummaryTestStore(t)
			query := `SELECT project, degree, request_id, changed_at_ms, first_broken_request_id, broken_since_ms, version FROM project_summary WHERE queue = ? ORDER BY project ASC LIMIT ?`
			rows := sqlmock.NewRows([]string{"project", "degree", "request_id", "changed_at_ms", "first_broken_request_id", "broken_since_ms", "version"}).AddRow("b", 0, 2, 1000, 0, 0, 1).AddRow("c", 1, 2, 1000, 1, 500, 1)
			if after == "" {
				mock.ExpectQuery(query).WithArgs("queue/main", 3).WillReturnRows(rows)
			} else {
				query = `SELECT project, degree, request_id, changed_at_ms, first_broken_request_id, broken_since_ms, version FROM project_summary WHERE queue = ? AND project > ? ORDER BY project ASC LIMIT ?`
				mock.ExpectQuery(query).WithArgs("queue/main", after, 3).WillReturnRows(rows)
			}
			got, err := store.List(context.Background(), storage.ProjectSummaryRange{AfterProject: after, Limit: 3})
			require.NoError(t, err)
			require.Len(t, got, 2)
			require.Zero(t, got[0].Degree)
			require.Equal(t, "c", got[1].Project)
		})
	}
	for _, test := range []string{"query", "scan", "iteration"} {
		t.Run(test, func(t *testing.T) {
			mock, store := newProjectSummaryTestStore(t)
			expected := mock.ExpectQuery(`SELECT project, degree, request_id, changed_at_ms, first_broken_request_id, broken_since_ms, version FROM project_summary WHERE queue = ? ORDER BY project ASC LIMIT ?`).WithArgs("queue/main", 1)
			if test == "query" {
				expected.WillReturnError(assert.AnError)
			} else if test == "scan" {
				expected.WillReturnRows(sqlmock.NewRows([]string{"wrong"}).AddRow(1))
			} else {
				expected.WillReturnRows(sqlmock.NewRows([]string{"project", "degree", "request_id", "changed_at_ms", "first_broken_request_id", "broken_since_ms", "version"}).AddRow("p", 0, 2, 1000, 0, 0, 1).RowError(0, assert.AnError))
			}
			got, err := store.List(context.Background(), storage.ProjectSummaryRange{Limit: 1})
			require.Error(t, err)
			require.Empty(t, got)
		})
	}
	_, store := newProjectSummaryTestStore(t)
	_, err := store.List(context.Background(), storage.ProjectSummaryRange{})
	require.Error(t, err)
}
