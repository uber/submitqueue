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

type fixSummaryStore struct {
	db    *sql.DB
	scope tally.Scope
	queue string
}

// NewFixSummaryStore binds request fix summaries to one queue.
func NewFixSummaryStore(db *sql.DB, scope tally.Scope, queue string) storage.FixSummaryStore {
	return &fixSummaryStore{db: db, scope: scope, queue: queue}
}

func (s *fixSummaryStore) Get(ctx context.Context, requestID int64, executorID, fixID string) (summary entity.FixSummary, retErr error) {
	op := metrics.Begin(s.scope, "get", metrics.StorageLatencyBuckets)
	defer func() { op.Complete(retErr) }()

	if err := entity.ValidateRequestID(requestID); err != nil {
		return summary, err
	}
	summary = entity.FixSummary{RequestID: requestID, ExecutorID: executorID, FixID: fixID}
	err := s.db.QueryRowContext(ctx, `SELECT submitted_at_ms, dispatched_at_ms, available_at_ms, change_url, version
		FROM fix_summary WHERE queue = ? AND request_id = ? AND executor_id = ? AND fix_id = ?`,
		s.queue, requestID, executorID, fixID).Scan(&summary.SubmittedAtMs, &summary.DispatchedAtMs, &summary.AvailableAtMs, &summary.ChangeURL, &summary.Version)
	if errors.Is(err, sql.ErrNoRows) {
		return entity.FixSummary{}, storage.WrapNotFound(err)
	}
	if err != nil {
		return entity.FixSummary{}, fmt.Errorf("get fix summary: %w", err)
	}
	return summary, nil
}

func (s *fixSummaryStore) List(ctx context.Context, requestID int64, bounds storage.FixSummaryRange) (_ []entity.FixSummary, retErr error) {
	op := metrics.Begin(s.scope, "list", metrics.StorageLatencyBuckets)
	defer func() { op.Complete(retErr) }()
	if err := entity.ValidateRequestID(requestID); err != nil {
		return nil, err
	}
	if bounds.Limit <= 0 || (bounds.AfterExecutorID == "") != (bounds.AfterFixID == "") {
		return nil, fmt.Errorf("fix summary range requires a positive limit and both cursor components or neither")
	}
	query := `SELECT executor_id, fix_id, submitted_at_ms, dispatched_at_ms, available_at_ms, change_url, version
		FROM fix_summary WHERE queue = ? AND request_id = ?`
	args := []any{s.queue, requestID}
	if bounds.AfterExecutorID != "" {
		query += ` AND (executor_id > ? OR (executor_id = ? AND fix_id > ?))`
		args = append(args, bounds.AfterExecutorID, bounds.AfterExecutorID, bounds.AfterFixID)
	}
	rows, err := s.db.QueryContext(ctx, query+` ORDER BY executor_id, fix_id LIMIT ?`, append(args, bounds.Limit)...)
	if err != nil {
		return nil, fmt.Errorf("list fix summaries: %w", err)
	}
	defer rows.Close()

	var summaries []entity.FixSummary
	for rows.Next() {
		summary := entity.FixSummary{RequestID: requestID}
		if err := rows.Scan(&summary.ExecutorID, &summary.FixID, &summary.SubmittedAtMs, &summary.DispatchedAtMs,
			&summary.AvailableAtMs, &summary.ChangeURL, &summary.Version); err != nil {
			return nil, fmt.Errorf("scan fix summary: %w", err)
		}
		summaries = append(summaries, summary)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate fix summaries: %w", err)
	}
	return summaries, nil
}

func (s *fixSummaryStore) Create(ctx context.Context, summary entity.FixSummary) (retErr error) {
	op := metrics.Begin(s.scope, "create", metrics.StorageLatencyBuckets)
	defer func() { op.Complete(retErr) }()

	if err := entity.ValidateRequestID(summary.RequestID); err != nil {
		return err
	}
	_, err := s.db.ExecContext(ctx, `INSERT INTO fix_summary
		(queue, request_id, executor_id, fix_id, submitted_at_ms, dispatched_at_ms, available_at_ms, change_url, version)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`, s.queue, summary.RequestID, summary.ExecutorID, summary.FixID,
		summary.SubmittedAtMs, summary.DispatchedAtMs, summary.AvailableAtMs, summary.ChangeURL, summary.Version)
	if isDuplicateEntry(err) {
		return storage.ErrAlreadyExists
	}
	if err != nil {
		return fmt.Errorf("create fix summary: %w", err)
	}
	return nil
}

func (s *fixSummaryStore) Update(ctx context.Context, summary entity.FixSummary, oldVersion, newVersion int32) (retErr error) {
	op := metrics.Begin(s.scope, "update", metrics.StorageLatencyBuckets)
	defer func() { op.Complete(retErr) }()

	if err := entity.ValidateRequestID(summary.RequestID); err != nil {
		return err
	}
	result, err := s.db.ExecContext(ctx, `UPDATE fix_summary SET submitted_at_ms = ?, dispatched_at_ms = ?,
		available_at_ms = ?, change_url = ?, version = ? WHERE queue = ? AND request_id = ? AND executor_id = ? AND fix_id = ? AND version = ?`,
		summary.SubmittedAtMs, summary.DispatchedAtMs, summary.AvailableAtMs, summary.ChangeURL, newVersion,
		s.queue, summary.RequestID, summary.ExecutorID, summary.FixID, oldVersion)
	if err != nil {
		return fmt.Errorf("update fix summary: %w", err)
	}
	rows, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("read fix summary update count: %w", err)
	}
	if rows != 1 {
		return storage.ErrVersionMismatch
	}
	return nil
}
