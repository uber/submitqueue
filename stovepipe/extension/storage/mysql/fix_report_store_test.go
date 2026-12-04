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
	"database/sql"
	"encoding/json"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	mysql "github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"
	"github.com/uber/submitqueue/stovepipe/entity"
	"github.com/uber/submitqueue/stovepipe/extension/storage"
)

func TestFixReportStore(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	backend := &fixReportStore{db: db, queue: "main"}
	report := entity.FixReport{Queue: "main", ExecutorID: "repair", FixID: "42", Payload: json.RawMessage(`{"results":[]}`)}

	mock.ExpectExec("INSERT INTO fix_report").WithArgs("main", "repair", "42", []byte(report.Payload)).WillReturnResult(sqlmock.NewResult(0, 1))
	require.NoError(t, backend.Create(t.Context(), report))
	mock.ExpectExec("INSERT INTO fix_report").WithArgs("main", "repair", "42", []byte(report.Payload)).WillReturnError(&mysql.MySQLError{Number: 1062})
	mock.ExpectExec("UPDATE fix_report SET payload_json").WithArgs([]byte(report.Payload), "main", "repair", "42").WillReturnResult(sqlmock.NewResult(0, 0))
	require.ErrorIs(t, backend.Create(t.Context(), report), storage.ErrAlreadyExists)

	query := `SELECT payload_json FROM fix_report WHERE queue=\? AND executor_id=\? AND fix_id=\?`
	mock.ExpectQuery(query).WithArgs("main", "repair", "42").WillReturnRows(sqlmock.NewRows([]string{"payload_json"}).AddRow([]byte(report.Payload)))
	got, err := backend.Get(t.Context(), "repair", "42", "")
	require.NoError(t, err)
	require.Equal(t, report, got)
	mock.ExpectQuery(query).WithArgs("main", "repair", "99").WillReturnError(sql.ErrNoRows)
	_, err = backend.Get(t.Context(), "repair", "99", "")
	require.ErrorIs(t, err, storage.ErrNotFound)

	report.Queue = "other"
	require.Error(t, backend.Create(t.Context(), report))
	require.NoError(t, mock.ExpectationsWereMet())
}
