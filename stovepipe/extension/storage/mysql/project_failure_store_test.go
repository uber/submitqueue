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
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	drivermysql "github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/uber/submitqueue/stovepipe/entity"
	"github.com/uber/submitqueue/stovepipe/extension/storage"
)

func newProjectFailureTestStore(t *testing.T) (sqlmock.Sqlmock, storage.ProjectFailureStore) {
	t.Helper()
	db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, mock.ExpectationsWereMet()); _ = db.Close() })
	return mock, NewProjectFailureStore(db, testMetrics(), "queue")
}

func TestProjectFailureCreate(t *testing.T) {
	for _, failure := range []error{nil, &drivermysql.MySQLError{Number: mysqlErrDuplicateEntry}, assert.AnError} {
		mock, store := newProjectFailureTestStore(t)
		entry := entity.ProjectFailure{Project: "service", RequestID: "10", URI: "git://repo/10", ObservedAtMs: 1000}
		expected := mock.ExpectExec("INSERT INTO project_failure (queue, project, request_order, uri, observed_at_ms) VALUES (?, ?, ?, ?, ?)").WithArgs("queue", entry.Project, int64(10), entry.URI, entry.ObservedAtMs)
		if failure == nil {
			expected.WillReturnResult(sqlmock.NewResult(0, 1))
		} else {
			expected.WillReturnError(failure)
		}
		err := store.Create(context.Background(), entry)
		switch failure {
		case nil:
			require.NoError(t, err)
		case assert.AnError:
			require.ErrorIs(t, err, assert.AnError)
		default:
			require.ErrorIs(t, err, storage.ErrAlreadyExists)
		}
	}
}

func TestProjectFailureList(t *testing.T) {
	mock, store := newProjectFailureTestStore(t)
	query := "SELECT request_order, uri, observed_at_ms FROM project_failure WHERE queue = ? AND project = ? AND request_order > ? ORDER BY request_order ASC LIMIT ?"
	mock.ExpectQuery(query).WithArgs("queue", "service", int64(9), 1).WillReturnRows(sqlmock.NewRows([]string{"request_order", "uri", "observed_at_ms"}).AddRow(10, "git://repo/10", 1000))
	rows, err := store.List(context.Background(), "service", "9", 1)
	require.NoError(t, err)
	require.Equal(t, []entity.ProjectFailure{{Project: "service", RequestID: "10", URI: "git://repo/10", ObservedAtMs: 1000}}, rows)
	mock.ExpectQuery(query).WillReturnError(assert.AnError)
	_, err = store.List(context.Background(), "service", "", 1)
	require.ErrorIs(t, err, assert.AnError)
	mock.ExpectQuery(query).WillReturnRows(sqlmock.NewRows([]string{"invalid"}).AddRow("invalid"))
	_, err = store.List(context.Background(), "service", "", 1)
	require.Error(t, err)
	mock.ExpectQuery(query).WillReturnRows(sqlmock.NewRows([]string{"request_order", "uri", "observed_at_ms"}).AddRow(10, "uri", 1000).RowError(0, sql.ErrConnDone))
	_, err = store.List(context.Background(), "service", "", 1)
	require.ErrorIs(t, err, sql.ErrConnDone)
}

func TestProjectFailureRejectsInvalidInput(t *testing.T) {
	_, store := newProjectFailureTestStore(t)
	require.Error(t, store.Create(context.Background(), entity.ProjectFailure{Project: "service", RequestID: "1"}))
	for _, bounds := range []struct {
		project, after string
		limit          int
	}{{"service", "", 0}, {"", "", 1}, {"service", "01", 1}} {
		_, err := store.List(context.Background(), bounds.project, bounds.after, bounds.limit)
		require.Error(t, err)
	}
}
