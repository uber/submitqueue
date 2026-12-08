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

type projectSummaryStore struct {
	db    *sql.DB
	scope tally.Scope
	queue string
}

func NewProjectSummaryStore(db *sql.DB, scope tally.Scope, queue string) storage.ProjectSummaryStore {
	return &projectSummaryStore{db: db, scope: scope, queue: queue}
}

func (s *projectSummaryStore) Create(ctx context.Context, summary entity.ProjectSummary) (retErr error) {
	op := metrics.Begin(s.scope, "create", metrics.StorageLatencyBuckets)
	defer func() { op.Complete(retErr) }()

	if err := summary.Validate(); err != nil {
		return err
	}
	if err := validateProjectKey(s.queue, summary.Project); err != nil {
		return err
	}

	_, err := s.db.ExecContext(ctx, `
		INSERT INTO project_summary (queue, project, degree, request_id, changed_at_ms, first_broken_request_id, broken_since_ms, version)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
		s.queue, summary.Project, summary.Degree, summary.RequestID, summary.ChangedAtMs,
		summary.FirstBrokenRequestID, summary.BrokenSinceMs, summary.Version)
	if isDuplicateEntry(err) {
		return storage.ErrAlreadyExists
	}
	if err != nil {
		return fmt.Errorf("create project summary: %w", err)
	}
	return nil
}

func (s *projectSummaryStore) Get(ctx context.Context, project string) (summary entity.ProjectSummary, retErr error) {
	op := metrics.Begin(s.scope, "get", metrics.StorageLatencyBuckets)
	defer func() { op.Complete(retErr) }()

	if project == "" {
		return summary, fmt.Errorf("project summary requires a project")
	}
	if err := validateProjectKey(s.queue, project); err != nil {
		return summary, err
	}

	err := s.db.QueryRowContext(ctx, `
		SELECT project, degree, request_id, changed_at_ms, first_broken_request_id, broken_since_ms, version
		FROM project_summary WHERE queue = ? AND project = ?`,
		s.queue, project,
	).Scan(&summary.Project, &summary.Degree, &summary.RequestID, &summary.ChangedAtMs,
		&summary.FirstBrokenRequestID, &summary.BrokenSinceMs, &summary.Version)
	if errors.Is(err, sql.ErrNoRows) {
		return entity.ProjectSummary{}, storage.WrapNotFound(err)
	}
	if err != nil {
		return entity.ProjectSummary{}, fmt.Errorf("get project summary: %w", err)
	}
	return summary, nil
}

func (s *projectSummaryStore) Update(ctx context.Context, summary entity.ProjectSummary, oldVersion, newVersion int32) (retErr error) {
	op := metrics.Begin(s.scope, "update", metrics.StorageLatencyBuckets)
	defer func() { op.Complete(retErr) }()

	replacement := summary
	replacement.Version = newVersion
	if err := replacement.Validate(); err != nil {
		return err
	}
	if err := validateProjectKey(s.queue, summary.Project); err != nil {
		return err
	}
	if oldVersion <= 0 {
		return fmt.Errorf("project summary guard version must be positive")
	}

	result, err := s.db.ExecContext(ctx, `
		UPDATE project_summary SET degree = ?, request_id = ?, changed_at_ms = ?, first_broken_request_id = ?, broken_since_ms = ?, version = ?
		WHERE queue = ? AND project = ? AND version = ?`,
		summary.Degree, summary.RequestID, summary.ChangedAtMs, summary.FirstBrokenRequestID,
		summary.BrokenSinceMs, newVersion, s.queue, summary.Project, oldVersion)
	if err != nil {
		return fmt.Errorf("update project summary: %w", err)
	}
	rows, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("read project summary update count: %w", err)
	}
	if rows != 1 {
		return storage.ErrVersionMismatch
	}
	return nil
}

func (s *projectSummaryStore) List(ctx context.Context, bounds storage.ProjectSummaryRange) (summaries []entity.ProjectSummary, retErr error) {
	op := metrics.Begin(s.scope, "list", metrics.StorageLatencyBuckets)
	defer func() { op.Complete(retErr) }()
	if err := validateProjectKey(s.queue, bounds.AfterProject); err != nil {
		return nil, err
	}
	if bounds.Limit <= 0 {
		return nil, fmt.Errorf("project summary range requires a positive limit")
	}
	query := `SELECT project, degree, request_id, changed_at_ms, first_broken_request_id, broken_since_ms, version FROM project_summary WHERE queue = ? ORDER BY project ASC LIMIT ?`
	args := []any{s.queue, bounds.Limit}
	if bounds.AfterProject != "" {
		query = `SELECT project, degree, request_id, changed_at_ms, first_broken_request_id, broken_since_ms, version FROM project_summary WHERE queue = ? AND project > ? ORDER BY project ASC LIMIT ?`
		args = []any{s.queue, bounds.AfterProject, bounds.Limit}
	}
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list project summaries: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var summary entity.ProjectSummary
		if err := rows.Scan(&summary.Project, &summary.Degree, &summary.RequestID, &summary.ChangedAtMs, &summary.FirstBrokenRequestID, &summary.BrokenSinceMs, &summary.Version); err != nil {
			return nil, fmt.Errorf("scan project summary: %w", err)
		}
		summaries = append(summaries, summary)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read project summaries: %w", err)
	}
	return summaries, nil
}

func validateProjectKey(queue, project string) error {
	if queue == "" || len(queue) > 255 {
		return fmt.Errorf("project storage requires a queue of at most 255 bytes")
	}
	if len(project) > 1020 {
		return fmt.Errorf("project storage project exceeds 1020-byte limit")
	}
	return nil
}

var _ storage.ProjectSummaryStore = (*projectSummaryStore)(nil)
