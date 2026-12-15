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
	"fmt"

	"github.com/uber-go/tally"
	"github.com/uber/submitqueue/platform/base/id"
	"github.com/uber/submitqueue/platform/metrics"
	"github.com/uber/submitqueue/stovepipe/entity"
	"github.com/uber/submitqueue/stovepipe/extension/storage"
)

type issueLogByAcceptanceStore struct {
	db    *sql.DB
	scope tally.Scope
	queue string
}

// NewIssueLogByAcceptanceStore creates a MySQL-backed IssueLogByAcceptanceStore for the bound queue.
func NewIssueLogByAcceptanceStore(db *sql.DB, scope tally.Scope, queue string) storage.IssueLogByAcceptanceStore {
	return &issueLogByAcceptanceStore{db: db, scope: scope, queue: queue}
}

func (s *issueLogByAcceptanceStore) Create(ctx context.Context, entry entity.IssueLogByAcceptance) (retErr error) {
	op := metrics.Begin(s.scope, "create", metrics.StorageLatencyBuckets)
	defer func() { op.Complete(retErr) }()

	if entry.AcceptedAtMs <= 0 {
		return fmt.Errorf("issue log by acceptance entry requires a positive acceptance time")
	}
	if err := id.Validate(entry.RequestID); err != nil {
		return fmt.Errorf("invalid issue history request ID: %w", err)
	}
	if err := s.validateIssueKey(entry.TaskID, entry.UnitID); err != nil {
		return err
	}
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO issue_log_by_acceptance (queue, task_id, unit_id, accepted_at_ms, request_id)
		VALUES (?, ?, ?, ?, ?)`,
		s.queue, entry.TaskID, entry.UnitID, entry.AcceptedAtMs, entry.RequestID)
	if isDuplicateEntry(err) {
		return storage.ErrAlreadyExists
	}
	if err != nil {
		return fmt.Errorf("create issue log by acceptance entry: %w", err)
	}
	return nil
}

func (s *issueLogByAcceptanceStore) List(ctx context.Context, bounds storage.RequestAcceptanceRange) ([]entity.IssueLogByAcceptance, error) {
	return s.listEntries(ctx, "", "", bounds)
}

func (s *issueLogByAcceptanceStore) ListByIssue(ctx context.Context, taskID, unitID string, bounds storage.RequestAcceptanceRange) ([]entity.IssueLogByAcceptance, error) {
	if taskID == "" {
		return nil, fmt.Errorf("listing by issue requires a nonempty task ID")
	}
	return s.listEntries(ctx, taskID, unitID, bounds)
}

func (s *issueLogByAcceptanceStore) listEntries(ctx context.Context, taskID, unitID string, bounds storage.RequestAcceptanceRange) (entries []entity.IssueLogByAcceptance, retErr error) {
	op := metrics.Begin(s.scope, "list", metrics.StorageLatencyBuckets)
	defer func() { op.Complete(retErr) }()

	if err := s.validateIssueKey(taskID, unitID); err != nil {
		return nil, err
	}
	if err := validateRequestAcceptanceRange(bounds); err != nil {
		return nil, err
	}
	cursor := bounds.Before
	if cursor.RequestID != "" {
		if err := id.Validate(cursor.RequestID); err != nil {
			return nil, fmt.Errorf("invalid issue history request cursor: %w", err)
		}
	}
	query := `SELECT accepted_at_ms, request_id FROM issue_log_by_acceptance
		WHERE queue = ? AND task_id = ? AND unit_id = ? AND accepted_at_ms >= ? AND accepted_at_ms < ?`
	args := []any{s.queue, taskID, unitID, bounds.AcceptedAtOrAfterMs, bounds.AcceptedBeforeMs}
	if cursor.RequestID != "" {
		query += ` AND (accepted_at_ms < ? OR (accepted_at_ms = ? AND request_id < ?))`
		args = append(args, cursor.AcceptedAtMs, cursor.AcceptedAtMs, cursor.RequestID)
	}
	query += " ORDER BY accepted_at_ms DESC, request_id DESC LIMIT ?"
	args = append(args, bounds.Limit)
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list issue log by acceptance entries: %w", err)
	}
	defer rows.Close()

	entries = make([]entity.IssueLogByAcceptance, 0)
	for rows.Next() {
		entry := entity.IssueLogByAcceptance{TaskID: taskID, UnitID: unitID}
		if err := rows.Scan(&entry.AcceptedAtMs, &entry.RequestID); err != nil {
			return nil, fmt.Errorf("scan issue log by acceptance entry: %w", err)
		}
		entries = append(entries, entry)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate issue log by acceptance entries: %w", err)
	}
	return entries, nil
}

func (s *issueLogByAcceptanceStore) validateIssueKey(taskID, unitID string) error {
	if taskID == "" && unitID != "" {
		return fmt.Errorf("empty task ID requires an empty unit ID")
	}
	return validateBuildIssueKey(s.queue, "", taskID, unitID)
}

var _ storage.IssueLogByAcceptanceStore = (*issueLogByAcceptanceStore)(nil)
