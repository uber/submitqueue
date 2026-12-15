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
	"database/sql/driver"
	"strings"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/uber/submitqueue/stovepipe/entity"
	"github.com/uber/submitqueue/stovepipe/extension/storage"
)

func newIssueLogByAcceptanceStoreTest(t *testing.T) (sqlmock.Sqlmock, storage.IssueLogByAcceptanceStore) {
	t.Helper()
	db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
	require.NoError(t, err)
	t.Cleanup(func() { db.Close() })
	return mock, NewIssueLogByAcceptanceStore(db, testMetrics(), "queue")
}

func TestIssueLogByAcceptanceCreate(t *testing.T) {
	for _, directory := range []struct{ name, task, unit string }{
		{"queue", "", ""}, {"issue", "test", "unit"}, {"task-wide", "test", ""},
	} {
		t.Run(directory.name, func(t *testing.T) {
			for _, tt := range []struct {
				name        string
				dbErr, want error
			}{
				{name: "created"},
				{name: "duplicate", dbErr: &mysql.MySQLError{Number: mysqlErrDuplicateEntry}, want: storage.ErrAlreadyExists},
				{name: "database failure", dbErr: assert.AnError, want: assert.AnError},
				{name: "canceled", dbErr: context.Canceled, want: context.Canceled},
			} {
				t.Run(tt.name, func(t *testing.T) {
					mock, store := newIssueLogByAcceptanceStoreTest(t)
					mapping := entity.IssueLogByAcceptance{TaskID: directory.task, UnitID: directory.unit, AcceptedAtMs: 100, RequestID: "42"}
					write := mock.ExpectExec(`INSERT INTO issue_log_by_acceptance (queue, task_id, unit_id, accepted_at_ms, request_id) VALUES (?, ?, ?, ?, ?)`).
						WithArgs("queue", directory.task, directory.unit, int64(100), "42")
					if tt.dbErr != nil {
						write.WillReturnError(tt.dbErr)
					} else {
						write.WillReturnResult(sqlmock.NewResult(0, 1))
					}
					err := store.Create(t.Context(), mapping)
					if tt.want != nil {
						require.ErrorIs(t, err, tt.want)
					} else {
						require.NoError(t, err)
					}
					require.NoError(t, mock.ExpectationsWereMet())
				})
			}
		})
	}
}

func TestIssueLogByAcceptanceRejectsInvalidReferences(t *testing.T) {
	for _, tt := range []struct {
		name   string
		mutate func(*entity.IssueLogByAcceptance)
	}{
		{"queue unit without task", func(m *entity.IssueLogByAcceptance) { m.TaskID = ""; m.UnitID = "unit" }},
		{"long task", func(m *entity.IssueLogByAcceptance) { m.TaskID = strings.Repeat("t", 256) }},
		{"long unit", func(m *entity.IssueLogByAcceptance) { m.UnitID = strings.Repeat("é", 513) }},
		{"missing request", func(m *entity.IssueLogByAcceptance) { m.RequestID = "" }},
		{"noncanonical request", func(m *entity.IssueLogByAcceptance) { m.RequestID = "042" }},
		{"out-of-range request", func(m *entity.IssueLogByAcceptance) { m.RequestID = "9223372036854775808" }},
		{"unknown acceptance", func(m *entity.IssueLogByAcceptance) { m.AcceptedAtMs = 0 }},
		{"negative acceptance", func(m *entity.IssueLogByAcceptance) { m.AcceptedAtMs = -1 }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			mock, store := newIssueLogByAcceptanceStoreTest(t)
			mapping := entity.IssueLogByAcceptance{TaskID: "test", AcceptedAtMs: 100, RequestID: "42"}
			tt.mutate(&mapping)
			require.Error(t, store.Create(t.Context(), mapping))
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestIssueLogByAcceptanceList(t *testing.T) {
	const query = `SELECT accepted_at_ms, request_id FROM issue_log_by_acceptance
		WHERE queue = ? AND task_id = ? AND unit_id = ? AND accepted_at_ms >= ? AND accepted_at_ms < ?`
	const cursorQuery = ` AND (accepted_at_ms < ? OR (accepted_at_ms = ? AND request_id < ?))`
	const order = ` ORDER BY accepted_at_ms DESC, request_id DESC LIMIT ?`
	for _, directory := range []struct{ name, task, unit string }{
		{"queue", "", ""}, {"issue", "test", "unit"}, {"task-wide", "test", ""},
	} {
		t.Run(directory.name, func(t *testing.T) {
			rows := func() *sqlmock.Rows { return sqlmock.NewRows([]string{"accepted_at_ms", "request_id"}) }
			mapping := entity.IssueLogByAcceptance{TaskID: directory.task, UnitID: directory.unit, AcceptedAtMs: 100, RequestID: "41"}
			for _, tt := range []struct {
				name   string
				cursor storage.RequestAcceptanceCursor
				rows   *sqlmock.Rows
				dbErr  error
				want   []entity.IssueLogByAcceptance
				fails  bool
			}{
				{name: "first page", rows: rows().AddRow(100, "41"), want: []entity.IssueLogByAcceptance{mapping}},
				{name: "continuation", cursor: storage.RequestAcceptanceCursor{AcceptedAtMs: 150, RequestID: "42"}, rows: rows().AddRow(100, "41"), want: []entity.IssueLogByAcceptance{mapping}},
				{name: "empty", rows: rows(), want: []entity.IssueLogByAcceptance{}},
				{name: "query failure", dbErr: assert.AnError, fails: true},
				{name: "canceled", dbErr: context.Canceled, fails: true},
				{name: "scan failure", rows: rows().AddRow("invalid", "41"), fails: true},
				{name: "iteration failure", rows: rows().AddRow(100, "41").AddRow(99, "40").RowError(1, assert.AnError), fails: true},
			} {
				t.Run(tt.name, func(t *testing.T) {
					mock, store := newIssueLogByAcceptanceStoreTest(t)
					q := query
					args := []driver.Value{"queue", directory.task, directory.unit, int64(50), int64(200)}
					if tt.cursor.RequestID != "" {
						q += cursorQuery
						args = append(args, int64(150), int64(150), "42")
					}
					read := mock.ExpectQuery(q + order).WithArgs(append(args, 2)...)
					if tt.dbErr != nil {
						read.WillReturnError(tt.dbErr)
					} else {
						read.WillReturnRows(tt.rows).RowsWillBeClosed()
					}
					bounds := storage.RequestAcceptanceRange{AcceptedAtOrAfterMs: 50, AcceptedBeforeMs: 200, Before: tt.cursor, Limit: 2}
					var got []entity.IssueLogByAcceptance
					var err error
					if directory.name == "queue" {
						got, err = store.List(t.Context(), bounds)
					} else {
						got, err = store.ListByIssue(t.Context(), directory.task, directory.unit, bounds)
					}
					if tt.fails {
						require.Error(t, err)
						require.Nil(t, got)
					} else {
						require.NoError(t, err)
						require.Equal(t, tt.want, got)
					}
					require.NoError(t, mock.ExpectationsWereMet())
				})
			}
		})
	}
}

func TestIssueLogByAcceptanceRejectsInvalidRanges(t *testing.T) {
	for _, tt := range []struct {
		name   string
		bounds storage.RequestAcceptanceRange
	}{
		{"negative lower", storage.RequestAcceptanceRange{AcceptedAtOrAfterMs: -1, AcceptedBeforeMs: 200, Limit: 1}},
		{"empty window", storage.RequestAcceptanceRange{AcceptedAtOrAfterMs: 100, AcceptedBeforeMs: 100, Limit: 1}},
		{"inverted window", storage.RequestAcceptanceRange{AcceptedAtOrAfterMs: 200, AcceptedBeforeMs: 100, Limit: 1}},
		{"zero limit", storage.RequestAcceptanceRange{AcceptedBeforeMs: 200}},
		{"negative limit", storage.RequestAcceptanceRange{AcceptedBeforeMs: 200, Limit: -1}},
		{"cursor missing time", storage.RequestAcceptanceRange{AcceptedBeforeMs: 200, Limit: 1, Before: storage.RequestAcceptanceCursor{RequestID: "42"}}},
		{"cursor missing request", storage.RequestAcceptanceRange{AcceptedBeforeMs: 200, Limit: 1, Before: storage.RequestAcceptanceCursor{AcceptedAtMs: 100}}},
		{"negative cursor time", storage.RequestAcceptanceRange{AcceptedBeforeMs: 200, Limit: 1, Before: storage.RequestAcceptanceCursor{AcceptedAtMs: -1, RequestID: "42"}}},
		{"noncanonical cursor", storage.RequestAcceptanceRange{AcceptedBeforeMs: 200, Limit: 1, Before: storage.RequestAcceptanceCursor{AcceptedAtMs: 100, RequestID: "042"}}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			mock, store := newIssueLogByAcceptanceStoreTest(t)
			_, err := store.List(t.Context(), tt.bounds)
			require.Error(t, err)
			_, err = store.ListByIssue(t.Context(), "test", "unit", tt.bounds)
			require.Error(t, err)
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestIssueLogByAcceptanceRejectsInvalidIssueSelectors(t *testing.T) {
	for _, tt := range []struct{ name, task, unit string }{
		{"empty issue", "", ""}, {"unit without task", "", "unit"},
		{"long task", strings.Repeat("t", 256), ""}, {"long unit", "test", strings.Repeat("é", 513)},
	} {
		t.Run(tt.name, func(t *testing.T) {
			mock, store := newIssueLogByAcceptanceStoreTest(t)
			_, err := store.ListByIssue(t.Context(), tt.task, tt.unit, storage.RequestAcceptanceRange{AcceptedBeforeMs: 200, Limit: 1})
			require.Error(t, err)
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}
