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
	"github.com/uber/submitqueue/platform/base/id"
	"github.com/uber/submitqueue/platform/metrics"
	"github.com/uber/submitqueue/stovepipe/entity"
	"github.com/uber/submitqueue/stovepipe/extension/storage"
)

type projectLogStore struct {
	db    *sql.DB
	scope tally.Scope
	queue string
}

// NewProjectLogStore binds immutable project history to a queue over the shared database.
func NewProjectLogStore(db *sql.DB, scope tally.Scope, queue string) storage.ProjectLogStore {
	return &projectLogStore{db: db, scope: scope, queue: queue}
}

func (s *projectLogStore) Create(ctx context.Context, log entity.ProjectLog) (retErr error) {
	op := metrics.Begin(s.scope, "create", metrics.StorageLatencyBuckets)
	defer func() { op.Complete(retErr) }()

	if err := log.Validate(); err != nil {
		return err
	}
	if err := s.validateKey(log.Project, log.RequestID); err != nil {
		return err
	}

	_, err := s.db.ExecContext(ctx, `
		INSERT INTO project_log (queue, project, request_id, degree, timestamp_ms, state_source, first_broken_request_id, broken_since_ms)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
		s.queue, log.Project, log.RequestID, log.Degree, log.TimestampMs, log.StateSource, log.FirstBrokenRequestID, log.BrokenSinceMs)
	if isDuplicateEntry(err) {
		return storage.ErrAlreadyExists
	}
	if err != nil {
		return fmt.Errorf("create project log: %w", err)
	}
	return nil
}

func (s *projectLogStore) Get(ctx context.Context, project, requestID string) (log entity.ProjectLog, retErr error) {
	op := metrics.Begin(s.scope, "get", metrics.StorageLatencyBuckets)
	defer func() { op.Complete(retErr) }()

	if err := s.validateKey(project, requestID); err != nil {
		return entity.ProjectLog{}, err
	}

	err := s.db.QueryRowContext(ctx, `
		SELECT project, request_id, degree, timestamp_ms, state_source, first_broken_request_id, broken_since_ms
		FROM project_log WHERE queue = ? AND project = ? AND request_id = ?`,
		s.queue, project, requestID,
	).Scan(&log.Project, &log.RequestID, &log.Degree, &log.TimestampMs, &log.StateSource, &log.FirstBrokenRequestID, &log.BrokenSinceMs)
	if errors.Is(err, sql.ErrNoRows) {
		return entity.ProjectLog{}, storage.WrapNotFound(err)
	}
	if err != nil {
		return entity.ProjectLog{}, fmt.Errorf("get project log: %w", err)
	}
	return log, nil
}

func (s *projectLogStore) List(ctx context.Context, requestID string, bounds storage.ProjectLogRange) (logs []entity.ProjectLog, retErr error) {
	op := metrics.Begin(s.scope, "list", metrics.StorageLatencyBuckets)
	defer func() { op.Complete(retErr) }()

	if err := id.Validate(requestID); err != nil {
		return nil, fmt.Errorf("invalid project log request ID: %w", err)
	}
	if err := validateProjectKey(s.queue, bounds.AfterProject); err != nil {
		return nil, err
	}
	if bounds.Limit <= 0 {
		return nil, fmt.Errorf("project log range requires a positive limit")
	}
	query := `
		SELECT project, request_id, degree, timestamp_ms, state_source, first_broken_request_id, broken_since_ms
		FROM project_log WHERE queue = ? AND request_id = ?`
	args := []any{s.queue, requestID}
	if bounds.AfterProject != "" {
		query += " AND project > ?"
		args = append(args, bounds.AfterProject)
	}
	query += " ORDER BY project ASC LIMIT ?"
	args = append(args, bounds.Limit)
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list project logs: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var log entity.ProjectLog
		if err := rows.Scan(&log.Project, &log.RequestID, &log.Degree, &log.TimestampMs, &log.StateSource, &log.FirstBrokenRequestID, &log.BrokenSinceMs); err != nil {
			return nil, fmt.Errorf("scan project log: %w", err)
		}
		logs = append(logs, log)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read project logs: %w", err)
	}
	return logs, nil
}

func (s *projectLogStore) validateKey(project, requestID string) error {
	if project == "" {
		return fmt.Errorf("project log requires a project")
	}
	if err := validateProjectKey(s.queue, project); err != nil {
		return err
	}
	if err := id.Validate(requestID); err != nil {
		return fmt.Errorf("invalid project log request ID: %w", err)
	}
	return nil
}

var _ storage.ProjectLogStore = (*projectLogStore)(nil)
