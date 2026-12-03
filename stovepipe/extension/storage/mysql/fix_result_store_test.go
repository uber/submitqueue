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

func TestFixResultStore(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	backend := &fixResultStore{db: db, queue: "main"}
	result := entity.FixResult{Queue: "main", ExecutorID: "repair", FixID: "42", ResultJSON: json.RawMessage(`{"results":[]}`)}

	mock.ExpectExec("INSERT INTO fix_result").WithArgs("main", "repair", "42", []byte(result.ResultJSON)).WillReturnResult(sqlmock.NewResult(0, 1))
	require.NoError(t, backend.Create(t.Context(), result))
	mock.ExpectExec("INSERT INTO fix_result").WithArgs("main", "repair", "42", []byte(result.ResultJSON)).WillReturnError(&mysql.MySQLError{Number: 1062})
	require.ErrorIs(t, backend.Create(t.Context(), result), storage.ErrAlreadyExists)

	query := `SELECT result_json FROM fix_result WHERE queue=\? AND executor_id=\? AND fix_id=\?`
	mock.ExpectQuery(query).WithArgs("main", "repair", "42").WillReturnRows(sqlmock.NewRows([]string{"result_json"}).AddRow([]byte(result.ResultJSON)))
	got, err := backend.Get(t.Context(), "repair", "42")
	require.NoError(t, err)
	require.Equal(t, result, got)
	mock.ExpectQuery(query).WithArgs("main", "repair", "99").WillReturnError(sql.ErrNoRows)
	_, err = backend.Get(t.Context(), "repair", "99")
	require.ErrorIs(t, err, storage.ErrNotFound)

	result.Queue = "other"
	require.Error(t, backend.Create(t.Context(), result))
	require.NoError(t, mock.ExpectationsWereMet())
}
