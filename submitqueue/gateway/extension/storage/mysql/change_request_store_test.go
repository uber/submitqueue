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

func TestChangeRequestStore(t *testing.T) {
	mapping := entity.ChangeRequest{Queue: "q", ChangeURI: "phab://review.example.com/D1", ChangeVersion: "", ReceivedAtMs: 100, RequestID: "9"}
	t.Run("duplicate insert is immutable", func(t *testing.T) {
		db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
		require.NoError(t, err)
		defer db.Close()
		store := NewChangeRequestStore(db, tally.NoopScope, "q")
		mock.ExpectExec(`INSERT INTO change_request (queue, change_uri, change_version, received_at_ms, request_id) VALUES (?, ?, ?, ?, ?)`).WithArgs("q", mapping.ChangeURI, "", int64(100), "9").WillReturnError(&mysql.MySQLError{Number: 1062})
		require.ErrorIs(t, store.Create(context.Background(), mapping), storage.ErrAlreadyExists)
		require.NoError(t, mock.ExpectationsWereMet())
	})
	for _, continuation := range []bool{false, true} {
		t.Run(map[bool]string{false: "first prefix page", true: "exclusive cursor"}[continuation], func(t *testing.T) {
			db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
			require.NoError(t, err)
			defer db.Close()
			store := NewChangeRequestStore(db, tally.NoopScope, "q")
			bounds := storage.ChangeRequestRange{ChangeURI: mapping.ChangeURI, ReceivedBeforeMs: 200, Limit: 2}
			query := listChangeRequestsQuery
			args := []any{"q", mapping.ChangeURI, "", int64(200)}
			if continuation {
				query = listChangeRequestsBeforeQuery
				bounds.Before = storage.RequestReceiptCursor{ReceivedAtMs: 100, RequestID: "9"}
				args = append(args, int64(100), int64(100), "9")
			}
			args = append(args, 2)
			expected := mock.ExpectQuery(query)
			if continuation {
				expected.WithArgs(args[0], args[1], args[2], args[3], args[4], args[5], args[6], args[7])
			} else {
				expected.WithArgs(args[0], args[1], args[2], args[3], args[4])
			}
			expected.WillReturnRows(sqlmock.NewRows([]string{"queue", "change_uri", "change_version", "received_at_ms", "request_id"}).AddRow(mapping.Queue, mapping.ChangeURI, mapping.ChangeVersion, mapping.ReceivedAtMs, mapping.RequestID))
			got, err := store.List(context.Background(), bounds)
			require.NoError(t, err)
			assert.Equal(t, []entity.ChangeRequest{mapping}, got)
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
	t.Run("reject invalid keys without queries", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		defer db.Close()
		store := NewChangeRequestStore(db, tally.NoopScope, "other")
		require.Error(t, store.Create(context.Background(), mapping))
		_, err = store.List(context.Background(), storage.ChangeRequestRange{})
		require.Error(t, err)
		require.NoError(t, mock.ExpectationsWereMet())
	})
	t.Run("read outage remains error", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		defer db.Close()
		store := NewChangeRequestStore(db, tally.NoopScope, "q")
		failure := errors.New("read failed")
		mock.ExpectQuery("SELECT").WillReturnError(failure)
		_, err = store.List(context.Background(), storage.ChangeRequestRange{ChangeURI: mapping.ChangeURI, ReceivedBeforeMs: 200, Limit: 2})
		require.ErrorIs(t, err, failure)
		require.NoError(t, mock.ExpectationsWereMet())
	})
}
