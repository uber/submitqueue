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
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	drivermysql "github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/uber/submitqueue/stovepipe/entity"
	"github.com/uber/submitqueue/stovepipe/extension/storage"
)

func newBrokenProjectTestStore(t *testing.T) (sqlmock.Sqlmock, storage.BrokenProjectStore) {
	t.Helper()
	db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, mock.ExpectationsWereMet()); _ = db.Close() })
	return mock, NewBrokenProjectStore(db, testMetrics(), "queue/main")
}

func TestBrokenProjectCreate(t *testing.T) {
	for _, failure := range []error{nil, &drivermysql.MySQLError{Number: mysqlErrDuplicateEntry}, assert.AnError} {
		mock, store := newBrokenProjectTestStore(t)
		expected := mock.ExpectExec("INSERT INTO broken_project (queue, request_order, project) VALUES (?, ?, ?)").WithArgs("queue/main", int64(10), "service")
		if failure == nil {
			expected.WillReturnResult(sqlmock.NewResult(0, 1))
		} else {
			expected.WillReturnError(failure)
		}
		err := store.Create(context.Background(), entity.BrokenProject{Project: "service", RequestID: "10"})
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

func TestBrokenProjectDelete(t *testing.T) {
	for _, failure := range []error{nil, assert.AnError} {
		mock, store := newBrokenProjectTestStore(t)
		expected := mock.ExpectExec("DELETE FROM broken_project WHERE queue = ? AND request_order = ? AND project = ?").WithArgs("queue/main", int64(9), "service")
		if failure == nil {
			expected.WillReturnResult(sqlmock.NewResult(0, 0))
		} else {
			expected.WillReturnError(failure)
		}
		err := store.Delete(context.Background(), entity.BrokenProject{Project: "service", RequestID: "9"})
		if failure == nil {
			require.NoError(t, err)
		} else {
			require.ErrorIs(t, err, failure)
		}
	}
}

func TestBrokenProjectList(t *testing.T) {
	for _, cursor := range []entity.BrokenProject{{}, {RequestID: "10", Project: "a"}} {
		mock, store := newBrokenProjectTestStore(t)
		query := "SELECT request_order, project FROM broken_project WHERE queue = ? AND request_order > ? ORDER BY request_order ASC, project ASC LIMIT ?"
		var expected *sqlmock.ExpectedQuery
		if cursor.RequestID != "" {
			query = "SELECT request_order, project FROM broken_project WHERE queue = ? AND request_order > ? AND (request_order > ? OR (request_order = ? AND project > ?)) ORDER BY request_order ASC, project ASC LIMIT ?"
			expected = mock.ExpectQuery(query).WithArgs("queue/main", int64(9), int64(10), int64(10), "a", 2)
		} else {
			expected = mock.ExpectQuery(query).WithArgs("queue/main", int64(9), 2)
		}
		expected.WillReturnRows(sqlmock.NewRows([]string{"request_order", "project"}).AddRow(10, "b").AddRow(11, "a"))
		rows, err := store.List(context.Background(), storage.BrokenProjectRange{AfterRequestID: "9", After: cursor, Limit: 2})
		require.NoError(t, err)
		require.Equal(t, []entity.BrokenProject{{RequestID: "10", Project: "b"}, {RequestID: "11", Project: "a"}}, rows)
		mock.ExpectQuery(query).WillReturnError(assert.AnError)
		_, err = store.List(context.Background(), storage.BrokenProjectRange{AfterRequestID: "9", After: cursor, Limit: 2})
		require.ErrorIs(t, err, assert.AnError)
		mock.ExpectQuery(query).WillReturnRows(sqlmock.NewRows([]string{"invalid"}).AddRow("invalid"))
		_, err = store.List(context.Background(), storage.BrokenProjectRange{AfterRequestID: "9", After: cursor, Limit: 2})
		require.Error(t, err)
	}
}

func TestBrokenProjectInvalidKeys(t *testing.T) {
	_, store := newBrokenProjectTestStore(t)
	for _, entry := range []entity.BrokenProject{{}, {Project: "a"}, {RequestID: "1"}, {Project: "a", RequestID: "01"}} {
		require.Error(t, store.Create(context.Background(), entry))
		require.Error(t, store.Delete(context.Background(), entry))
	}
	for _, bounds := range []storage.BrokenProjectRange{{}, {Limit: -1}, {AfterRequestID: "01", Limit: 1}, {After: entity.BrokenProject{RequestID: "1"}, Limit: 1}, {AfterRequestID: "2", After: entity.BrokenProject{RequestID: "1", Project: "a"}, Limit: 1}} {
		_, err := store.List(context.Background(), bounds)
		require.Error(t, err)
	}
}
