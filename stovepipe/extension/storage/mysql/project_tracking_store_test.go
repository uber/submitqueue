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
	getProjectTrackingSQL    = `SELECT request_id, cursor_project, phase, version FROM project_tracking WHERE queue = ?`
	insertProjectTrackingSQL = `INSERT INTO project_tracking (queue, request_id, cursor_project, phase, version) VALUES (?, ?, ?, ?, ?)`
	updateProjectTrackingSQL = `UPDATE project_tracking SET request_id = ?, cursor_project = ?, phase = ?, version = ? WHERE queue = ? AND version = ?`
)

func newProjectTrackingTestStore(t *testing.T) (sqlmock.Sqlmock, storage.ProjectTrackingStore) {
	t.Helper()
	db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, mock.ExpectationsWereMet())
		_ = db.Close()
	})
	return mock, NewProjectTrackingStore(db, testMetrics(), "queue/main")
}

func TestProjectTrackingStoreGet(t *testing.T) {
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
			mock, store := newProjectTrackingTestStore(t)
			state := entity.ProjectTrackingState{RequestID: int64(10), CursorProject: "service", Phase: entity.ProjectTrackingPhaseFinalizing, Version: 2}
			expected := mock.ExpectQuery(getProjectTrackingSQL).WithArgs("queue/main")
			switch {
			case tt.dbErr != nil:
				expected.WillReturnError(tt.dbErr)
			case tt.badRow:
				expected.WillReturnRows(sqlmock.NewRows([]string{"invalid"}).AddRow("invalid"))
			default:
				expected.WillReturnRows(sqlmock.NewRows([]string{"request_id", "cursor_project", "phase", "version"}).
					AddRow(state.RequestID, state.CursorProject, state.Phase, state.Version))
			}

			got, err := store.Get(context.Background())
			switch {
			case tt.wantErr != nil:
				require.ErrorIs(t, err, tt.wantErr)
				require.Empty(t, got)
			case tt.badRow:
				require.Error(t, err)
				require.Empty(t, got)
			default:
				require.NoError(t, err)
				require.Equal(t, state, got)
			}
		})
	}
}

func TestProjectTrackingStoreCreate(t *testing.T) {
	for _, tt := range []struct {
		name           string
		dbErr, wantErr error
	}{
		{name: "created"},
		{"duplicate", &drivermysql.MySQLError{Number: mysqlErrDuplicateEntry}, storage.ErrAlreadyExists},
		{"database error", assert.AnError, assert.AnError},
	} {
		t.Run(tt.name, func(t *testing.T) {
			mock, store := newProjectTrackingTestStore(t)
			state := entity.ProjectTrackingState{RequestID: int64(10), Phase: entity.ProjectTrackingPhaseRefreshing, Version: 1}
			expected := mock.ExpectExec(insertProjectTrackingSQL).
				WithArgs("queue/main", state.RequestID, state.CursorProject, state.Phase, state.Version)
			if tt.dbErr != nil {
				expected.WillReturnError(tt.dbErr)
			} else {
				expected.WillReturnResult(sqlmock.NewResult(0, 1))
			}

			err := store.Create(context.Background(), state)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestProjectTrackingStoreUpdate(t *testing.T) {
	for _, tt := range []struct {
		name           string
		result         sql.Result
		dbErr, wantErr error
	}{
		{name: "caller-selected version", result: sqlmock.NewResult(0, 1)},
		{name: "missing or stale", result: sqlmock.NewResult(0, 0), wantErr: storage.ErrVersionMismatch},
		{name: "database error", dbErr: assert.AnError, wantErr: assert.AnError},
		{name: "row count error", result: sqlmock.NewErrorResult(assert.AnError), wantErr: assert.AnError},
	} {
		t.Run(tt.name, func(t *testing.T) {
			mock, store := newProjectTrackingTestStore(t)
			state := entity.ProjectTrackingState{RequestID: int64(10), CursorProject: "service", Phase: entity.ProjectTrackingPhaseRefreshing, Version: 1}
			original := state
			expected := mock.ExpectExec(updateProjectTrackingSQL).
				WithArgs(state.RequestID, state.CursorProject, state.Phase, 7, "queue/main", 1)
			if tt.dbErr != nil {
				expected.WillReturnError(tt.dbErr)
			} else {
				expected.WillReturnResult(tt.result)
			}

			err := store.Update(context.Background(), state, 1, 7)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, original, state)
		})
	}
}

func TestProjectTrackingStoreInvalidState(t *testing.T) {
	for _, tt := range []struct {
		name   string
		change func(*entity.ProjectTrackingState)
	}{
		{name: "invalid request", change: func(s *entity.ProjectTrackingState) { s.RequestID = int64(-1) }},
		{name: "long cursor", change: func(s *entity.ProjectTrackingState) { s.CursorProject = strings.Repeat("p", 1021) }},
		{name: "unknown phase", change: func(s *entity.ProjectTrackingState) { s.Phase = entity.ProjectTrackingPhaseUnknown }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			_, store := newProjectTrackingTestStore(t)
			state := entity.ProjectTrackingState{RequestID: int64(10), Phase: entity.ProjectTrackingPhaseRefreshing, Version: 1}
			tt.change(&state)
			require.Error(t, store.Create(context.Background(), state))
			require.Error(t, store.Update(context.Background(), state, 1, 2))
		})
	}
}

func TestProjectTrackingStoreInvalidVersions(t *testing.T) {
	for _, versions := range [][2]int32{{0, 2}, {-1, 2}, {1, 0}, {1, -1}} {
		_, store := newProjectTrackingTestStore(t)
		state := entity.ProjectTrackingState{RequestID: int64(10), Phase: entity.ProjectTrackingPhaseRefreshing, Version: 1}
		require.Error(t, store.Update(context.Background(), state, versions[0], versions[1]))
		state.Version = versions[0]
		if state.Version <= 0 {
			require.Error(t, store.Create(context.Background(), state))
		}
	}
}

func TestProjectTrackingStoreInvalidQueue(t *testing.T) {
	for _, queue := range []string{"", strings.Repeat("q", 256)} {
		_, store := newProjectTrackingTestStore(t)
		store.(*projectTrackingStore).queue = queue
		state := entity.ProjectTrackingState{RequestID: int64(10), Phase: entity.ProjectTrackingPhaseRefreshing, Version: 1}
		_, err := store.Get(context.Background())
		require.Error(t, err)
		require.Error(t, store.Create(context.Background(), state))
		require.Error(t, store.Update(context.Background(), state, 1, 2))
	}
}
