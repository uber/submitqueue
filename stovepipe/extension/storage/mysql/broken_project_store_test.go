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
	"database/sql/driver"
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
	insertBrokenProjectSQL  = `INSERT INTO broken_project (queue, project, first_broken_request_id) VALUES (?, ?, ?)`
	getBrokenProjectSQL     = `SELECT project, first_broken_request_id FROM broken_project WHERE queue = ? AND project = ?`
	replaceBrokenProjectSQL = `UPDATE broken_project SET first_broken_request_id = ? WHERE queue = ? AND project = ? AND first_broken_request_id = ?`
	deleteBrokenProjectSQL  = `DELETE FROM broken_project WHERE queue = ? AND project = ? AND first_broken_request_id = ?`
)

func newBrokenProjectTestStore(t *testing.T) (sqlmock.Sqlmock, storage.BrokenProjectStore) {
	t.Helper()
	db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, mock.ExpectationsWereMet())
		_ = db.Close()
	})
	return mock, NewBrokenProjectStore(db, testMetrics(), "queue/main")
}

func TestBrokenProjectCreate(t *testing.T) {
	for _, tt := range []struct {
		name           string
		dbErr, wantErr error
	}{
		{name: "created"},
		{"duplicate", &drivermysql.MySQLError{Number: mysqlErrDuplicateEntry}, storage.ErrAlreadyExists},
		{"database error", assert.AnError, assert.AnError},
	} {
		t.Run(tt.name, func(t *testing.T) {
			mock, store := newBrokenProjectTestStore(t)
			entry := entity.BrokenProject{Project: "service", FirstBrokenRequestID: int64(9)}
			expected := mock.ExpectExec(insertBrokenProjectSQL).WithArgs("queue/main", entry.Project, entry.FirstBrokenRequestID)
			if tt.dbErr == nil {
				expected.WillReturnResult(sqlmock.NewResult(0, 1))
			} else {
				expected.WillReturnError(tt.dbErr)
			}

			err := store.Create(context.Background(), entry)
			if tt.wantErr == nil {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, tt.wantErr)
			}
		})
	}
}

func TestBrokenProjectGet(t *testing.T) {
	for _, tt := range []struct {
		name           string
		dbErr, wantErr error
		badRow         bool
	}{
		{name: "found"},
		{name: "missing", dbErr: sql.ErrNoRows, wantErr: storage.ErrNotFound},
		{name: "database error", dbErr: assert.AnError, wantErr: assert.AnError},
		{name: "invalid row", badRow: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			mock, store := newBrokenProjectTestStore(t)
			expected := mock.ExpectQuery(getBrokenProjectSQL).WithArgs("queue/main", "service")
			entry := entity.BrokenProject{Project: "service", FirstBrokenRequestID: int64(9)}
			switch {
			case tt.dbErr != nil:
				expected.WillReturnError(tt.dbErr)
			case tt.badRow:
				expected.WillReturnRows(sqlmock.NewRows([]string{"invalid"}).AddRow("invalid"))
			default:
				expected.WillReturnRows(sqlmock.NewRows([]string{"project", "first_broken_request_id"}).AddRow(entry.Project, entry.FirstBrokenRequestID))
			}

			got, err := store.Get(context.Background(), entry.Project)
			switch {
			case tt.wantErr != nil:
				require.ErrorIs(t, err, tt.wantErr)
				require.Empty(t, got)
			case tt.badRow:
				require.Error(t, err)
				require.Empty(t, got)
			default:
				require.NoError(t, err)
				require.Equal(t, entry, got)
			}
		})
	}
}

func TestBrokenProjectConditionalWrites(t *testing.T) {
	for _, operation := range []struct {
		name  string
		query string
		args  []driver.Value
		apply func(storage.BrokenProjectStore) (bool, error)
	}{
		{
			name: "replace", query: replaceBrokenProjectSQL,
			args: []driver.Value{int64(10), "queue/main", "service", int64(9)},
			apply: func(store storage.BrokenProjectStore) (bool, error) {
				return store.Replace(context.Background(), entity.BrokenProject{Project: "service", FirstBrokenRequestID: int64(10)}, 9)
			},
		},
		{
			name: "delete", query: deleteBrokenProjectSQL,
			args: []driver.Value{"queue/main", "service", int64(9)},
			apply: func(store storage.BrokenProjectStore) (bool, error) {
				return store.Delete(context.Background(), entity.BrokenProject{Project: "service", FirstBrokenRequestID: int64(9)})
			},
		},
	} {
		t.Run(operation.name, func(t *testing.T) {
			for _, tt := range []struct {
				name           string
				result         sql.Result
				dbErr, wantErr error
				changed        bool
			}{
				{name: "matched opening", result: sqlmock.NewResult(0, 1), changed: true},
				{name: "missing or different opening", result: sqlmock.NewResult(0, 0)},
				{name: "database error", dbErr: assert.AnError, wantErr: assert.AnError},
				{name: "row count error", result: sqlmock.NewErrorResult(assert.AnError), wantErr: assert.AnError},
			} {
				t.Run(tt.name, func(t *testing.T) {
					mock, store := newBrokenProjectTestStore(t)
					expected := mock.ExpectExec(operation.query).WithArgs(operation.args...)
					if tt.dbErr != nil {
						expected.WillReturnError(tt.dbErr)
					} else {
						expected.WillReturnResult(tt.result)
					}

					changed, err := operation.apply(store)
					if tt.wantErr != nil {
						require.ErrorIs(t, err, tt.wantErr)
					} else {
						require.NoError(t, err)
					}
					require.Equal(t, tt.changed, changed)
				})
			}
		})
	}
}

func TestBrokenProjectReplaceUnchangedOpening(t *testing.T) {
	_, store := newBrokenProjectTestStore(t)
	replaced, err := store.Replace(context.Background(), entity.BrokenProject{Project: "service", FirstBrokenRequestID: int64(9)}, 9)
	require.NoError(t, err)
	require.False(t, replaced)
}

func TestBrokenProjectList(t *testing.T) {
	for _, tt := range []struct {
		name         string
		after        string
		empty        bool
		queryErr     error
		iterationErr error
		badRow       bool
	}{
		{name: "first page"},
		{name: "after project", after: "a"},
		{name: "exhausted", after: "z", empty: true},
		{name: "query error", queryErr: assert.AnError},
		{name: "iteration error", iterationErr: assert.AnError},
		{name: "invalid row", badRow: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			mock, store := newBrokenProjectTestStore(t)
			query := listBrokenProjectsQuery
			args := []driver.Value{"queue/main", 2}
			if tt.after != "" {
				query = listBrokenProjectsAfterCursorQuery
				args = []driver.Value{"queue/main", tt.after, 2}
			}
			expected := mock.ExpectQuery(query).WithArgs(args...)
			rows := sqlmock.NewRows([]string{"project", "first_broken_request_id"})
			if !tt.empty {
				rows.AddRow("b", "9").AddRow("c", "10")
			}
			switch {
			case tt.queryErr != nil:
				expected.WillReturnError(tt.queryErr)
			case tt.badRow:
				expected.WillReturnRows(sqlmock.NewRows([]string{"invalid"}).AddRow("invalid"))
			default:
				if tt.iterationErr != nil {
					rows.RowError(1, tt.iterationErr)
				}
				expected.WillReturnRows(rows)
			}

			got, err := store.List(context.Background(), storage.BrokenProjectRange{AfterProject: tt.after, Limit: 2})
			switch {
			case tt.queryErr != nil || tt.iterationErr != nil:
				require.ErrorIs(t, err, assert.AnError)
				require.Empty(t, got)
			case tt.badRow:
				require.Error(t, err)
				require.Empty(t, got)
			case tt.empty:
				require.NoError(t, err)
				require.Empty(t, got)
			default:
				require.NoError(t, err)
				require.Equal(t, []entity.BrokenProject{{Project: "b", FirstBrokenRequestID: int64(9)}, {Project: "c", FirstBrokenRequestID: int64(10)}}, got)
			}
		})
	}
}

func TestBrokenProjectInvalidKeys(t *testing.T) {
	for _, tt := range []struct {
		name  string
		entry entity.BrokenProject
	}{
		{name: "empty project", entry: entity.BrokenProject{FirstBrokenRequestID: int64(1)}},
		{name: "long project", entry: entity.BrokenProject{Project: strings.Repeat("p", 1021), FirstBrokenRequestID: int64(1)}},
		{name: "missing request", entry: entity.BrokenProject{Project: "service"}},
		{name: "invalid request", entry: entity.BrokenProject{Project: "service", FirstBrokenRequestID: int64(-1)}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			_, store := newBrokenProjectTestStore(t)
			require.Error(t, store.Create(context.Background(), tt.entry))
			_, err := store.Replace(context.Background(), tt.entry, 2)
			require.Error(t, err)
			_, err = store.Delete(context.Background(), tt.entry)
			require.Error(t, err)
		})
	}

	for _, project := range []string{"", strings.Repeat("p", 1021)} {
		_, store := newBrokenProjectTestStore(t)
		_, err := store.Get(context.Background(), project)
		require.Error(t, err)
	}
	for _, bounds := range []storage.BrokenProjectRange{{}, {Limit: -1}, {AfterProject: strings.Repeat("p", 1021), Limit: 1}} {
		_, store := newBrokenProjectTestStore(t)
		_, err := store.List(context.Background(), bounds)
		require.Error(t, err)
	}
	for _, expected := range []int64{0, -1} {
		_, store := newBrokenProjectTestStore(t)
		_, err := store.Replace(context.Background(), entity.BrokenProject{Project: "service", FirstBrokenRequestID: int64(2)}, expected)
		require.Error(t, err)
	}
}

func TestBrokenProjectInvalidQueue(t *testing.T) {
	for _, queue := range []string{"", strings.Repeat("q", 256)} {
		_, store := newBrokenProjectTestStore(t)
		store.(*brokenProjectStore).queue = queue
		entry := entity.BrokenProject{Project: "service", FirstBrokenRequestID: int64(1)}
		require.Error(t, store.Create(context.Background(), entry))
		_, err := store.Get(context.Background(), entry.Project)
		require.Error(t, err)
		_, err = store.Replace(context.Background(), entry, 2)
		require.Error(t, err)
		_, err = store.Delete(context.Background(), entry)
		require.Error(t, err)
		_, err = store.List(context.Background(), storage.BrokenProjectRange{Limit: 1})
		require.Error(t, err)
	}
}
