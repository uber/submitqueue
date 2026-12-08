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
	"regexp"
	"strings"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/uber/submitqueue/stovepipe/entity"
	"github.com/uber/submitqueue/stovepipe/extension/storage"
)

func projectLogFixture() entity.ProjectLog {
	return entity.ProjectLog{Project: "service", RequestID: "10",
		TimestampMs: 2000, StateSource: entity.ProjectStateSourceFact, FirstBrokenRequestID: "9", BrokenSinceMs: 1000}
}

func TestProjectLogCreate(t *testing.T) {
	for _, test := range []struct {
		name                 string
		dbErr, errorExpected error
	}{
		{name: "created"},
		{name: "duplicate", dbErr: &mysql.MySQLError{Number: mysqlErrDuplicateEntry}, errorExpected: storage.ErrAlreadyExists},
		{name: "database error", dbErr: assert.AnError, errorExpected: assert.AnError},
		{name: "cancelled", dbErr: context.Canceled, errorExpected: context.Canceled},
	} {
		t.Run(test.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			store := NewProjectLogStore(db, testMetrics(), "queue")
			log := projectLogFixture()
			query := mock.ExpectExec(regexp.QuoteMeta(`INSERT INTO project_log (queue, project, request_id, degree, timestamp_ms, state_source, first_broken_request_id, broken_since_ms) VALUES (?, ?, ?, ?, ?, ?, ?, ?)`)).WithArgs("queue", log.Project, log.RequestID, log.Degree, log.TimestampMs, log.StateSource, log.FirstBrokenRequestID, log.BrokenSinceMs)
			if test.dbErr != nil {
				query.WillReturnError(test.dbErr)
			} else {
				query.WillReturnResult(sqlmock.NewResult(0, 1))
			}
			err = store.Create(context.Background(), log)
			if test.errorExpected != nil {
				require.ErrorIs(t, err, test.errorExpected)
			} else {
				require.NoError(t, err)
			}
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestProjectLogGet(t *testing.T) {
	for _, kind := range []string{"found", "missing", "database error", "scan error", "cancelled"} {
		t.Run(kind, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			store := NewProjectLogStore(db, testMetrics(), "queue")
			log := projectLogFixture()
			query := mock.ExpectQuery(regexp.QuoteMeta(`SELECT project, request_id, degree, timestamp_ms, state_source, first_broken_request_id, broken_since_ms FROM project_log WHERE queue = ? AND project = ? AND request_id = ?`)).WithArgs("queue", log.Project, log.RequestID)
			switch kind {
			case "missing":
				query.WillReturnError(sql.ErrNoRows)
			case "database error":
				query.WillReturnError(assert.AnError)
			case "cancelled":
				query.WillReturnError(context.Canceled)
			default:
				var degree any = log.Degree
				if kind == "scan error" {
					degree = "bad"
				}
				query.WillReturnRows(sqlmock.NewRows([]string{"project", "request_id", "degree", "timestamp_ms", "state_source", "first_broken_request_id", "broken_since_ms"}).AddRow(log.Project, log.RequestID, degree, log.TimestampMs, log.StateSource, log.FirstBrokenRequestID, log.BrokenSinceMs))
			}
			got, err := store.Get(context.Background(), log.Project, log.RequestID)
			switch kind {
			case "found":
				require.NoError(t, err)
				require.Equal(t, log, got)
			case "missing":
				require.ErrorIs(t, err, storage.ErrNotFound)
			case "database error":
				require.ErrorIs(t, err, assert.AnError)
			case "cancelled":
				require.ErrorIs(t, err, context.Canceled)
			default:
				require.Error(t, err)
			}
			if kind != "found" {
				require.Empty(t, got)
			}
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestProjectLogInvalidKeys(t *testing.T) {
	for _, test := range []struct {
		name    string
		change  func(*entity.ProjectLog, *string)
		message string
	}{
		{name: "empty queue", change: func(_ *entity.ProjectLog, q *string) { *q = "" }, message: "requires a queue"},
		{name: "oversized queue", change: func(_ *entity.ProjectLog, q *string) { *q = strings.Repeat("q", 256) }, message: "requires a queue"},
		{name: "empty project", change: func(l *entity.ProjectLog, _ *string) { l.Project = "" }, message: "requires a project"},
		{name: "oversized project", change: func(l *entity.ProjectLog, _ *string) { l.Project = strings.Repeat("p", 1021) }, message: "1020-byte limit"},
		{name: "noncanonical request", change: func(l *entity.ProjectLog, _ *string) { l.RequestID = "010" }, message: "invalid project log request"},
		{name: "overflow request", change: func(l *entity.ProjectLog, _ *string) { l.RequestID = "9223372036854775808" }, message: "invalid project log request"},
	} {
		t.Run(test.name, func(t *testing.T) {
			db, _, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			log, queue := projectLogFixture(), "queue"
			test.change(&log, &queue)
			store := NewProjectLogStore(db, testMetrics(), queue)
			require.ErrorContains(t, store.Create(context.Background(), log), test.message)
			_, err = store.Get(context.Background(), log.Project, log.RequestID)
			require.ErrorContains(t, err, test.message)
		})
	}
}

func TestProjectLogCreateValidatesPayload(t *testing.T) {
	for _, test := range []struct {
		name    string
		change  func(*entity.ProjectLog)
		message string
	}{
		{"timestamp", func(log *entity.ProjectLog) { log.TimestampMs = 0 }, "positive timestamp"},
		{"unset source", func(log *entity.ProjectLog) { log.StateSource = "" }, "invalid project state source"},
		{"invalid source", func(log *entity.ProjectLog) { log.StateSource = "other" }, "invalid project state source"},
	} {
		t.Run(test.name, func(t *testing.T) {
			db, _, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			store := NewProjectLogStore(db, testMetrics(), "queue")
			log := projectLogFixture()
			test.change(&log)
			require.ErrorContains(t, store.Create(context.Background(), log), test.message)
		})
	}
}
