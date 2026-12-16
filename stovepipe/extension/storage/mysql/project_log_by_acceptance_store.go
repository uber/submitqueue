// Copyright (c) 2026 Uber Technologies, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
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
	"fmt"

	"github.com/uber-go/tally"
	"github.com/uber/submitqueue/platform/base/id"
	"github.com/uber/submitqueue/platform/metrics"
	"github.com/uber/submitqueue/stovepipe/entity"
	"github.com/uber/submitqueue/stovepipe/extension/storage"
)

type projectLogByAcceptanceStore struct {
	db    *sql.DB
	scope tally.Scope
	queue string
}

// NewProjectLogByAcceptanceStore creates a MySQL-backed ProjectLogByAcceptanceStore for the bound queue.
func NewProjectLogByAcceptanceStore(db *sql.DB, scope tally.Scope, queue string) storage.ProjectLogByAcceptanceStore {
	return &projectLogByAcceptanceStore{db: db, scope: scope, queue: queue}
}

func (s *projectLogByAcceptanceStore) Create(ctx context.Context, entry entity.ProjectLogByAcceptance) (retErr error) {
	op := metrics.Begin(s.scope, "create", metrics.StorageLatencyBuckets)
	defer func() { op.Complete(retErr) }()
	if entry.AcceptedAtMs <= 0 {
		return fmt.Errorf("project log by acceptance entry requires a positive acceptance time")
	}
	if err := id.Validate(entry.RequestID); err != nil {
		return fmt.Errorf("invalid project history request ID: %w", err)
	}
	if err := validateProjectKey(s.queue, entry.Project); err != nil {
		return err
	}
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO project_log_by_acceptance (queue, project, accepted_at_ms, request_id)
		VALUES (?, ?, ?, ?)`,
		s.queue, entry.Project, entry.AcceptedAtMs, entry.RequestID)
	if isDuplicateEntry(err) {
		return storage.ErrAlreadyExists
	}
	if err != nil {
		return fmt.Errorf("create project log by acceptance entry: %w", err)
	}
	return nil
}

func (s *projectLogByAcceptanceStore) List(ctx context.Context, bounds storage.RequestAcceptanceRange) ([]entity.ProjectLogByAcceptance, error) {
	return s.listEntries(ctx, "", bounds)
}

func (s *projectLogByAcceptanceStore) ListByProject(ctx context.Context, project string, bounds storage.RequestAcceptanceRange) ([]entity.ProjectLogByAcceptance, error) {
	if project == "" {
		return nil, fmt.Errorf("listing by project requires a nonempty project")
	}
	return s.listEntries(ctx, project, bounds)
}

func (s *projectLogByAcceptanceStore) listEntries(ctx context.Context, project string, bounds storage.RequestAcceptanceRange) (entries []entity.ProjectLogByAcceptance, retErr error) {
	op := metrics.Begin(s.scope, "list", metrics.StorageLatencyBuckets)
	defer func() { op.Complete(retErr) }()
	if err := validateProjectKey(s.queue, project); err != nil {
		return nil, err
	}
	if err := validateRequestAcceptanceRange(bounds); err != nil {
		return nil, err
	}
	cursor := bounds.Before
	if cursor.RequestID != "" {
		if err := id.Validate(cursor.RequestID); err != nil {
			return nil, fmt.Errorf("invalid project history request cursor: %w", err)
		}
	}
	query := `SELECT accepted_at_ms, request_id FROM project_log_by_acceptance
		WHERE queue = ? AND project = ? AND accepted_at_ms >= ? AND accepted_at_ms < ?`
	args := []any{s.queue, project, bounds.AcceptedAtOrAfterMs, bounds.AcceptedBeforeMs}
	if cursor.RequestID != "" {
		query += ` AND (accepted_at_ms < ? OR (accepted_at_ms = ? AND request_id < ?))`
		args = append(args, cursor.AcceptedAtMs, cursor.AcceptedAtMs, cursor.RequestID)
	}
	query += " ORDER BY accepted_at_ms DESC, request_id DESC LIMIT ?"
	args = append(args, bounds.Limit)
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list project log by acceptance entries: %w", err)
	}
	defer rows.Close()
	entries = make([]entity.ProjectLogByAcceptance, 0)
	for rows.Next() {
		entry := entity.ProjectLogByAcceptance{Project: project}
		if err := rows.Scan(&entry.AcceptedAtMs, &entry.RequestID); err != nil {
			return nil, fmt.Errorf("scan project log by acceptance entry: %w", err)
		}
		entries = append(entries, entry)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate project log by acceptance entries: %w", err)
	}
	return entries, nil
}

var _ storage.ProjectLogByAcceptanceStore = (*projectLogByAcceptanceStore)(nil)
