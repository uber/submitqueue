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

	"github.com/go-sql-driver/mysql"
	"github.com/uber-go/tally"
	"github.com/uber/submitqueue/platform/metrics"
	"github.com/uber/submitqueue/submitqueue/entity"
	"github.com/uber/submitqueue/submitqueue/extension/storage"
)

const listReviewRequestsQuery = `
 SELECT queue, review_uri, change_uri, received_at_ms, request_id FROM review_request
 WHERE queue = ? AND review_uri = ? AND change_uri = ? AND received_at_ms < ?
 ORDER BY received_at_ms DESC, request_id DESC LIMIT ?`

const listReviewRequestsBeforeQuery = `
 SELECT queue, review_uri, change_uri, received_at_ms, request_id FROM review_request
 WHERE queue = ? AND review_uri = ? AND change_uri = ? AND received_at_ms < ?
 AND (received_at_ms < ? OR (received_at_ms = ? AND request_id < ?))
 ORDER BY received_at_ms DESC, request_id DESC LIMIT ?`

type reviewRequestStore struct {
	db    *sql.DB
	scope tally.Scope
	queue string
}

// NewReviewRequestStore creates a queue-scoped review mapping store.
func NewReviewRequestStore(db *sql.DB, scope tally.Scope, queue string) storage.ReviewRequestStore {
	return &reviewRequestStore{db: db, scope: scope, queue: queue}
}

func (s *reviewRequestStore) Create(ctx context.Context, mapping entity.ReviewRequest) (retErr error) {
	op := metrics.Begin(s.scope, "create", metrics.StorageLatencyBuckets)
	defer func() { storage.CompleteCreateMetricsOp(op, retErr) }()
	if mapping.Queue != s.queue || mapping.ReceivedAtMs <= 0 || mapping.RequestID == "" ||
		len(mapping.RequestID) > 255 || mapping.ReviewURI == "" || len(mapping.ReviewURI) > 255 || len(mapping.ChangeURI) > 255 {
		return fmt.Errorf("invalid review mapping for bound queue %q", s.queue)
	}
	_, err := s.db.ExecContext(ctx, `INSERT INTO review_request (queue, review_uri, change_uri, received_at_ms, request_id) VALUES (?, ?, ?, ?, ?)`,
		mapping.Queue, mapping.ReviewURI, mapping.ChangeURI, mapping.ReceivedAtMs, mapping.RequestID)
	if err != nil {
		var mysqlErr *mysql.MySQLError
		if errors.As(err, &mysqlErr) && mysqlErr.Number == mysqlErrDuplicateEntry {
			return fmt.Errorf("review mapping request_id=%q: %w", mapping.RequestID, storage.ErrAlreadyExists)
		}
		return fmt.Errorf("failed to insert review mapping request_id=%q: %w", mapping.RequestID, err)
	}
	return nil
}

func (s *reviewRequestStore) List(ctx context.Context, bounds storage.ReviewRequestRange) (result []entity.ReviewRequest, retErr error) {
	op := metrics.Begin(s.scope, "list", metrics.StorageLatencyBuckets)
	defer func() { storage.CompleteReadMetricsOp(op, retErr) }()
	cursor := bounds.Before
	if bounds.ReviewURI == "" || len(bounds.ReviewURI) > 255 || len(bounds.ChangeURI) > 255 || bounds.ReceivedBeforeMs <= 0 || bounds.Limit <= 0 ||
		len(cursor.RequestID) > 255 || cursor.ReceivedAtMs < 0 || (cursor.ReceivedAtMs == 0) != (cursor.RequestID == "") || cursor.ReceivedAtMs >= bounds.ReceivedBeforeMs {
		return nil, fmt.Errorf("invalid review range")
	}
	query := listReviewRequestsQuery
	args := []any{s.queue, bounds.ReviewURI, bounds.ChangeURI, bounds.ReceivedBeforeMs}
	if cursor.ReceivedAtMs > 0 {
		query = listReviewRequestsBeforeQuery
		args = append(args, cursor.ReceivedAtMs, cursor.ReceivedAtMs, cursor.RequestID)
	}
	args = append(args, bounds.Limit)
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("failed to list review mappings queue=%q: %w", s.queue, err)
	}
	defer rows.Close()
	result = make([]entity.ReviewRequest, 0)
	for rows.Next() {
		var mapping entity.ReviewRequest
		if err := rows.Scan(&mapping.Queue, &mapping.ReviewURI, &mapping.ChangeURI, &mapping.ReceivedAtMs, &mapping.RequestID); err != nil {
			return nil, fmt.Errorf("failed to scan review mapping: %w", err)
		}
		result = append(result, mapping)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to iterate review mappings: %w", err)
	}
	return result, nil
}
