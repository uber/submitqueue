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
	"errors"
	"fmt"

	"github.com/uber-go/tally"
	"github.com/uber/submitqueue/platform/metrics"
	"github.com/uber/submitqueue/stovepipe/entity"
	"github.com/uber/submitqueue/stovepipe/extension/storage"
)

type projectTrackingStore struct {
	db    *sql.DB
	scope tally.Scope
	queue string
}

func NewProjectTrackingStore(db *sql.DB, scope tally.Scope, queue string) storage.ProjectTrackingStore {
	return &projectTrackingStore{db: db, scope: scope, queue: queue}
}

func (s *projectTrackingStore) Get(ctx context.Context) (state entity.ProjectTrackingState, retErr error) {
	op := metrics.Begin(s.scope, "get", metrics.StorageLatencyBuckets)
	defer func() { op.Complete(retErr) }()

	if err := validateProjectKey(s.queue, ""); err != nil {
		return state, err
	}

	err := s.db.QueryRowContext(ctx, `
		SELECT request_id, cursor_project, phase, version
		FROM project_tracking WHERE queue = ?`,
		s.queue,
	).Scan(&state.RequestID, &state.CursorProject, &state.Phase, &state.Version)
	if errors.Is(err, sql.ErrNoRows) {
		return entity.ProjectTrackingState{}, storage.WrapNotFound(err)
	}
	if err != nil {
		return entity.ProjectTrackingState{}, fmt.Errorf("read project tracking state: %w", err)
	}
	return state, nil
}

func (s *projectTrackingStore) Create(ctx context.Context, state entity.ProjectTrackingState) (retErr error) {
	op := metrics.Begin(s.scope, "create", metrics.StorageLatencyBuckets)
	defer func() { op.Complete(retErr) }()

	if err := s.validateState(state); err != nil {
		return err
	}

	_, err := s.db.ExecContext(ctx, `
		INSERT INTO project_tracking (queue, request_id, cursor_project, phase, version)
		VALUES (?, ?, ?, ?, ?)`,
		s.queue, state.RequestID, state.CursorProject, state.Phase, state.Version)
	if isDuplicateEntry(err) {
		return storage.ErrAlreadyExists
	}
	if err != nil {
		return fmt.Errorf("create project tracking state: %w", err)
	}
	return nil
}

func (s *projectTrackingStore) Update(ctx context.Context, state entity.ProjectTrackingState, oldVersion, newVersion int32) (retErr error) {
	op := metrics.Begin(s.scope, "update", metrics.StorageLatencyBuckets)
	defer func() { op.Complete(retErr) }()

	replacement := state
	replacement.Version = newVersion
	if err := s.validateState(replacement); err != nil {
		return err
	}
	if oldVersion <= 0 {
		return fmt.Errorf("project tracking guard version must be positive")
	}

	result, err := s.db.ExecContext(ctx, `
		UPDATE project_tracking SET request_id = ?, cursor_project = ?, phase = ?, version = ?
		WHERE queue = ? AND version = ?`,
		state.RequestID, state.CursorProject, state.Phase, newVersion, s.queue, oldVersion)
	if err != nil {
		return fmt.Errorf("update project tracking state: %w", err)
	}

	rows, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("read project tracking update count: %w", err)
	}
	if rows != 1 {
		return storage.ErrVersionMismatch
	}
	return nil
}

func (s *projectTrackingStore) validateState(state entity.ProjectTrackingState) error {
	if err := state.Validate(); err != nil {
		return err
	}
	return validateProjectKey(s.queue, state.CursorProject)
}

var _ storage.ProjectTrackingStore = (*projectTrackingStore)(nil)
