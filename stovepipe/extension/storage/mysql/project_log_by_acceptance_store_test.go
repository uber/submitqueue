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

func newProjectLogByAcceptanceStoreTest(t *testing.T) (sqlmock.Sqlmock, storage.ProjectLogByAcceptanceStore) {
	t.Helper()
	db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
	require.NoError(t, err)
	t.Cleanup(func() { db.Close() })
	return mock, NewProjectLogByAcceptanceStore(db, testMetrics(), "queue")
}

func TestProjectLogByAcceptanceCreate(t *testing.T) {
	for _, project := range []string{"", "service"} {
		for _, test := range []struct {
			name        string
			dbErr, want error
		}{
			{name: "created"},
			{name: "duplicate", dbErr: &mysql.MySQLError{Number: mysqlErrDuplicateEntry}, want: storage.ErrAlreadyExists},
			{name: "database failure", dbErr: assert.AnError, want: assert.AnError},
			{name: "canceled", dbErr: context.Canceled, want: context.Canceled},
		} {
			t.Run(project+"/"+test.name, func(t *testing.T) {
				mock, store := newProjectLogByAcceptanceStoreTest(t)
				entry := entity.ProjectLogByAcceptance{Project: project, AcceptedAtMs: 100, RequestID: "42"}
				write := mock.ExpectExec(`INSERT INTO project_log_by_acceptance (queue, project, accepted_at_ms, request_id) VALUES (?, ?, ?, ?)`).
					WithArgs("queue", project, int64(100), "42")
				if test.dbErr != nil {
					write.WillReturnError(test.dbErr)
				} else {
					write.WillReturnResult(sqlmock.NewResult(0, 1))
				}
				err := store.Create(t.Context(), entry)
				if test.want != nil {
					require.ErrorIs(t, err, test.want)
				} else {
					require.NoError(t, err)
				}
				require.NoError(t, mock.ExpectationsWereMet())
			})
		}
	}
}

func TestProjectLogByAcceptanceRejectsInvalidEntries(t *testing.T) {
	for _, test := range []struct {
		name   string
		change func(*entity.ProjectLogByAcceptance)
	}{
		{"long project", func(e *entity.ProjectLogByAcceptance) { e.Project = strings.Repeat("p", 1021) }},
		{"missing request", func(e *entity.ProjectLogByAcceptance) { e.RequestID = "" }},
		{"noncanonical request", func(e *entity.ProjectLogByAcceptance) { e.RequestID = "042" }},
		{"out of range request", func(e *entity.ProjectLogByAcceptance) { e.RequestID = "9223372036854775808" }},
		{"unknown acceptance", func(e *entity.ProjectLogByAcceptance) { e.AcceptedAtMs = 0 }},
		{"negative acceptance", func(e *entity.ProjectLogByAcceptance) { e.AcceptedAtMs = -1 }},
	} {
		t.Run(test.name, func(t *testing.T) {
			mock, store := newProjectLogByAcceptanceStoreTest(t)
			entry := entity.ProjectLogByAcceptance{Project: "service", AcceptedAtMs: 100, RequestID: "42"}
			test.change(&entry)
			require.Error(t, store.Create(t.Context(), entry))
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestProjectLogByAcceptanceList(t *testing.T) {
	const query = `SELECT accepted_at_ms, request_id FROM project_log_by_acceptance WHERE queue = ? AND project = ? AND accepted_at_ms >= ? AND accepted_at_ms < ?`
	const cursorQuery = ` AND (accepted_at_ms < ? OR (accepted_at_ms = ? AND request_id < ?))`
	const order = ` ORDER BY accepted_at_ms DESC, request_id DESC LIMIT ?`
	for _, project := range []string{"", "service"} {
		rows := func() *sqlmock.Rows { return sqlmock.NewRows([]string{"accepted_at_ms", "request_id"}) }
		entry := entity.ProjectLogByAcceptance{Project: project, AcceptedAtMs: 100, RequestID: "41"}
		for _, test := range []struct {
			name   string
			cursor storage.RequestAcceptanceCursor
			rows   *sqlmock.Rows
			dbErr  error
			want   []entity.ProjectLogByAcceptance
			fails  bool
		}{
			{name: "first page", rows: rows().AddRow(100, "41"), want: []entity.ProjectLogByAcceptance{entry}},
			{name: "continuation", cursor: storage.RequestAcceptanceCursor{AcceptedAtMs: 150, RequestID: "42"}, rows: rows().AddRow(100, "41"), want: []entity.ProjectLogByAcceptance{entry}},
			{name: "empty", rows: rows(), want: []entity.ProjectLogByAcceptance{}},
			{name: "query failure", dbErr: assert.AnError, fails: true},
			{name: "canceled", dbErr: context.Canceled, fails: true},
			{name: "scan failure", rows: rows().AddRow("invalid", "41"), fails: true},
			{name: "iteration failure", rows: rows().AddRow(100, "41").RowError(0, assert.AnError), fails: true},
		} {
			t.Run(project+"/"+test.name, func(t *testing.T) {
				mock, store := newProjectLogByAcceptanceStoreTest(t)
				q := query
				args := []driver.Value{"queue", project, int64(50), int64(200)}
				if test.cursor.RequestID != "" {
					q += cursorQuery
					args = append(args, int64(150), int64(150), "42")
				}
				read := mock.ExpectQuery(q + order).WithArgs(append(args, 2)...)
				if test.dbErr != nil {
					read.WillReturnError(test.dbErr)
				} else {
					read.WillReturnRows(test.rows).RowsWillBeClosed()
				}
				bounds := storage.RequestAcceptanceRange{AcceptedAtOrAfterMs: 50, AcceptedBeforeMs: 200, Before: test.cursor, Limit: 2}
				var got []entity.ProjectLogByAcceptance
				var err error
				if project == "" {
					got, err = store.List(t.Context(), bounds)
				} else {
					got, err = store.ListByProject(t.Context(), project, bounds)
				}
				if test.fails {
					require.Error(t, err)
					require.Nil(t, got)
				} else {
					require.NoError(t, err)
					require.Equal(t, test.want, got)
				}
				require.NoError(t, mock.ExpectationsWereMet())
			})
		}
	}
}

func TestProjectLogByAcceptanceRejectsInvalidReads(t *testing.T) {
	for _, bounds := range []storage.RequestAcceptanceRange{
		{AcceptedAtOrAfterMs: -1, AcceptedBeforeMs: 200, Limit: 1},
		{AcceptedAtOrAfterMs: 200, AcceptedBeforeMs: 200, Limit: 1},
		{AcceptedBeforeMs: 200},
		{AcceptedBeforeMs: 200, Limit: -1},
		{AcceptedBeforeMs: 200, Limit: 1, Before: storage.RequestAcceptanceCursor{RequestID: "42"}},
		{AcceptedBeforeMs: 200, Limit: 1, Before: storage.RequestAcceptanceCursor{AcceptedAtMs: 100}},
		{AcceptedBeforeMs: 200, Limit: 1, Before: storage.RequestAcceptanceCursor{AcceptedAtMs: 100, RequestID: "042"}},
	} {
		t.Run("range", func(t *testing.T) {
			mock, store := newProjectLogByAcceptanceStoreTest(t)
			_, err := store.List(t.Context(), bounds)
			require.Error(t, err)
			_, err = store.ListByProject(t.Context(), "service", bounds)
			require.Error(t, err)
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
	for _, project := range []string{"", strings.Repeat("p", 1021)} {
		t.Run("selector", func(t *testing.T) {
			mock, store := newProjectLogByAcceptanceStoreTest(t)
			_, err := store.ListByProject(t.Context(), project, storage.RequestAcceptanceRange{AcceptedBeforeMs: 200, Limit: 1})
			require.Error(t, err)
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}
