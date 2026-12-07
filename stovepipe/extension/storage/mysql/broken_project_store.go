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

const listBrokenProjectsQuery = `
	SELECT project, first_broken_request_id
	FROM broken_project WHERE queue = ?
	ORDER BY project ASC LIMIT ?`

const listBrokenProjectsAfterCursorQuery = `
	SELECT project, first_broken_request_id
	FROM broken_project WHERE queue = ? AND project > ?
	ORDER BY project ASC LIMIT ?`

type brokenProjectStore struct {
	db    *sql.DB
	scope tally.Scope
	queue string
}

func NewBrokenProjectStore(db *sql.DB, scope tally.Scope, queue string) storage.BrokenProjectStore {
	return &brokenProjectStore{db: db, scope: scope, queue: queue}
}

func (s *brokenProjectStore) Create(ctx context.Context, entry entity.BrokenProject) (retErr error) {
	op := metrics.Begin(s.scope, "create", metrics.StorageLatencyBuckets)
	defer func() { op.Complete(retErr) }()

	if err := s.validateEntry(entry); err != nil {
		return err
	}

	_, err := s.db.ExecContext(ctx,
		`INSERT INTO broken_project (queue, project, first_broken_request_id) VALUES (?, ?, ?)`,
		s.queue, entry.Project, entry.FirstBrokenRequestID)
	if isDuplicateEntry(err) {
		return storage.ErrAlreadyExists
	}
	if err != nil {
		return fmt.Errorf("create broken project: %w", err)
	}
	return nil
}

func (s *brokenProjectStore) Get(ctx context.Context, project string) (entry entity.BrokenProject, retErr error) {
	op := metrics.Begin(s.scope, "get", metrics.StorageLatencyBuckets)
	defer func() { op.Complete(retErr) }()

	if project == "" {
		return entry, fmt.Errorf("broken-project lookup requires a project")
	}
	if err := validateProjectKey(s.queue, project); err != nil {
		return entry, err
	}

	err := s.db.QueryRowContext(ctx,
		`SELECT project, first_broken_request_id FROM broken_project WHERE queue = ? AND project = ?`,
		s.queue, project,
	).Scan(&entry.Project, &entry.FirstBrokenRequestID)
	if errors.Is(err, sql.ErrNoRows) {
		return entity.BrokenProject{}, storage.WrapNotFound(err)
	}
	if err != nil {
		return entity.BrokenProject{}, fmt.Errorf("get broken project: %w", err)
	}
	return entry, nil
}

func (s *brokenProjectStore) Replace(ctx context.Context, entry entity.BrokenProject, expectedFirstBrokenRequestID string) (replaced bool, retErr error) {
	op := metrics.Begin(s.scope, "replace", metrics.StorageLatencyBuckets)
	defer func() { op.Complete(retErr) }()

	if err := s.validateEntry(entry); err != nil {
		return false, err
	}
	if err := id.Validate(expectedFirstBrokenRequestID); err != nil {
		return false, err
	}
	if entry.FirstBrokenRequestID == expectedFirstBrokenRequestID {
		return false, nil
	}

	result, err := s.db.ExecContext(ctx,
		`UPDATE broken_project SET first_broken_request_id = ? WHERE queue = ? AND project = ? AND first_broken_request_id = ?`,
		entry.FirstBrokenRequestID, s.queue, entry.Project, expectedFirstBrokenRequestID)
	if err != nil {
		return false, fmt.Errorf("replace broken project: %w", err)
	}
	rows, err := result.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("read broken-project replacement count: %w", err)
	}
	return rows == 1, nil
}

func (s *brokenProjectStore) Delete(ctx context.Context, entry entity.BrokenProject) (deleted bool, retErr error) {
	op := metrics.Begin(s.scope, "delete", metrics.StorageLatencyBuckets)
	defer func() { op.Complete(retErr) }()

	if err := s.validateEntry(entry); err != nil {
		return false, err
	}

	result, err := s.db.ExecContext(ctx,
		`DELETE FROM broken_project WHERE queue = ? AND project = ? AND first_broken_request_id = ?`,
		s.queue, entry.Project, entry.FirstBrokenRequestID)
	if err != nil {
		return false, fmt.Errorf("delete broken project: %w", err)
	}
	rows, err := result.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("read broken-project deletion count: %w", err)
	}
	return rows == 1, nil
}

func (s *brokenProjectStore) List(ctx context.Context, bounds storage.BrokenProjectRange) (entries []entity.BrokenProject, retErr error) {
	op := metrics.Begin(s.scope, "list", metrics.StorageLatencyBuckets)
	defer func() { op.Complete(retErr) }()

	if err := validateProjectKey(s.queue, bounds.AfterProject); err != nil {
		return nil, err
	}
	if bounds.Limit <= 0 {
		return nil, fmt.Errorf("broken-project range requires a positive limit")
	}

	query := listBrokenProjectsQuery
	args := []any{s.queue, bounds.Limit}
	if bounds.AfterProject != "" {
		query = listBrokenProjectsAfterCursorQuery
		args = []any{s.queue, bounds.AfterProject, bounds.Limit}
	}
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list broken projects: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var entry entity.BrokenProject
		if err := rows.Scan(&entry.Project, &entry.FirstBrokenRequestID); err != nil {
			return nil, fmt.Errorf("scan broken project: %w", err)
		}
		entries = append(entries, entry)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read broken projects: %w", err)
	}
	return entries, nil
}

func (s *brokenProjectStore) validateEntry(entry entity.BrokenProject) error {
	if entry.Project == "" {
		return fmt.Errorf("broken-project reference requires a project")
	}
	if err := validateProjectKey(s.queue, entry.Project); err != nil {
		return err
	}
	return id.Validate(entry.FirstBrokenRequestID)
}

var _ storage.BrokenProjectStore = (*brokenProjectStore)(nil)
