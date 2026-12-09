// Copyright (c) 2026 Uber Technologies, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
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
	"errors"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/uber-go/tally"
	"github.com/uber/submitqueue/submitqueue/entity"
	"github.com/uber/submitqueue/submitqueue/extension/storage"
)

func TestDependencyProjectionStoreReadsBoundQueueAndVersion(t *testing.T) {
	for _, scenario := range []string{"found", "missing", "other identity", "malformed", "backend failure"} {
		t.Run(scenario, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			store := NewBatchDependencyProjectionStore(db, tally.NoopScope, "q")
			value := entity.BatchDependencyProjection{Observation: entity.BatchDependencies{Queue: "q", BatchID: "100"}, Coherent: false, Conflicted: true, Version: 999}
			if scenario == "other identity" {
				value.Observation.Queue = "other"
			}
			encoded, err := json.Marshal(value)
			require.NoError(t, err)
			if scenario == "malformed" {
				encoded = []byte("{")
			}
			query := mock.ExpectQuery("SELECT snapshot, version FROM batch_dependency_projection").WithArgs("q", "100")
			switch scenario {
			case "missing":
				query.WillReturnError(sql.ErrNoRows)
			case "backend failure":
				query.WillReturnError(errors.New("offline"))
			default:
				query.WillReturnRows(sqlmock.NewRows([]string{"snapshot", "version"}).AddRow(encoded, 7))
			}
			got, err := store.Get(t.Context(), "100")
			if scenario == "found" {
				require.NoError(t, err)
				assert.Equal(t, int32(7), got.Version)
				assert.True(t, got.Conflicted)
			} else {
				require.Error(t, err)
				if scenario == "missing" {
					require.ErrorIs(t, err, storage.ErrNotFound)
				}
			}
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestDependencyProjectionStoreConditionalReplacement(t *testing.T) {
	for _, operation := range []string{"create", "duplicate", "update", "lost CAS", "wrong queue"} {
		t.Run(operation, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			store := NewBatchDependencyProjectionStore(db, tally.NoopScope, "q")
			value := entity.BatchDependencyProjection{Observation: entity.BatchDependencies{Queue: "q", BatchID: "100"}, Version: 1}
			switch operation {
			case "create":
				mock.ExpectExec("INSERT INTO batch_dependency_projection").WithArgs("q", "100", sqlmock.AnyArg(), int32(1)).WillReturnResult(sqlmock.NewResult(0, 1))
				err = store.Create(t.Context(), value)
			case "duplicate":
				mock.ExpectExec("INSERT INTO batch_dependency_projection").WillReturnError(&mysql.MySQLError{Number: mysqlErrDuplicateEntry})
				err = store.Create(t.Context(), value)
				require.ErrorIs(t, err, storage.ErrAlreadyExists)
			case "update", "lost CAS":
				count := int64(1)
				if operation == "lost CAS" {
					count = 0
				}
				mock.ExpectExec("UPDATE batch_dependency_projection SET snapshot").WithArgs(sqlmock.AnyArg(), int32(8), "q", "100", int32(7)).WillReturnResult(sqlmock.NewResult(0, count))
				err = store.Update(t.Context(), value, 7, 8)
				if operation == "lost CAS" {
					require.ErrorIs(t, err, storage.ErrVersionMismatch)
				}
			case "wrong queue":
				value.Observation.Queue = "other"
				err = store.Create(t.Context(), value)
				require.Error(t, err)
			}
			if operation == "create" || operation == "update" {
				require.NoError(t, err)
			}
			assert.Equal(t, int32(1), value.Version)
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}
