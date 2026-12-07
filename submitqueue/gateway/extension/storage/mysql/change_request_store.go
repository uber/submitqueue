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

const listChangeRequestsQuery = `
 SELECT queue, change_uri, change_version, received_at_ms, request_id FROM change_request
 WHERE queue = ? AND change_uri = ? AND change_version = ? AND received_at_ms < ?
 ORDER BY received_at_ms DESC, request_id DESC LIMIT ?`

const listChangeRequestsBeforeQuery = `
 SELECT queue, change_uri, change_version, received_at_ms, request_id FROM change_request
 WHERE queue = ? AND change_uri = ? AND change_version = ? AND received_at_ms < ?
 AND (received_at_ms < ? OR (received_at_ms = ? AND request_id < ?))
 ORDER BY received_at_ms DESC, request_id DESC LIMIT ?`

type changeRequestStore struct {
	db    *sql.DB
	scope tally.Scope
	queue string
}

// NewChangeRequestStore creates a queue-scoped logical-change mapping store.
func NewChangeRequestStore(db *sql.DB, scope tally.Scope, queue string) storage.ChangeRequestStore {
	return &changeRequestStore{db: db, scope: scope, queue: queue}
}

func (s *changeRequestStore) Create(ctx context.Context, mapping entity.ChangeRequest) (retErr error) {
	op := metrics.Begin(s.scope, "create", metrics.StorageLatencyBuckets)
	defer func() { storage.CompleteCreateMetricsOp(op, retErr) }()
	if mapping.Queue != s.queue || mapping.ReceivedAtMs <= 0 || mapping.RequestID == "" ||
		len(mapping.RequestID) > 255 || mapping.ChangeURI == "" || len(mapping.ChangeURI) > 255 || len(mapping.ChangeVersion) > 40 {
		return fmt.Errorf("invalid logical-change mapping for bound queue %q", s.queue)
	}
	_, err := s.db.ExecContext(ctx, `INSERT INTO change_request (queue, change_uri, change_version, received_at_ms, request_id) VALUES (?, ?, ?, ?, ?)`,
		mapping.Queue, mapping.ChangeURI, mapping.ChangeVersion, mapping.ReceivedAtMs, mapping.RequestID)
	if err != nil {
		var mysqlErr *mysql.MySQLError
		if errors.As(err, &mysqlErr) && mysqlErr.Number == mysqlErrDuplicateEntry {
			return fmt.Errorf("logical-change mapping request_id=%q: %w", mapping.RequestID, storage.ErrAlreadyExists)
		}
		return fmt.Errorf("failed to insert logical-change mapping request_id=%q: %w", mapping.RequestID, err)
	}
	return nil
}

func (s *changeRequestStore) List(ctx context.Context, bounds storage.ChangeRequestRange) (result []entity.ChangeRequest, retErr error) {
	op := metrics.Begin(s.scope, "list", metrics.StorageLatencyBuckets)
	defer func() { storage.CompleteReadMetricsOp(op, retErr) }()
	cursor := bounds.Before
	if bounds.ChangeURI == "" || len(bounds.ChangeURI) > 255 || len(bounds.ChangeVersion) > 40 || bounds.ReceivedBeforeMs <= 0 || bounds.Limit <= 0 ||
		len(cursor.RequestID) > 255 || cursor.ReceivedAtMs < 0 || (cursor.ReceivedAtMs == 0) != (cursor.RequestID == "") || cursor.ReceivedAtMs >= bounds.ReceivedBeforeMs {
		return nil, fmt.Errorf("invalid logical-change range")
	}
	query := listChangeRequestsQuery
	args := []any{s.queue, bounds.ChangeURI, bounds.ChangeVersion, bounds.ReceivedBeforeMs}
	if cursor.ReceivedAtMs > 0 {
		query = listChangeRequestsBeforeQuery
		args = append(args, cursor.ReceivedAtMs, cursor.ReceivedAtMs, cursor.RequestID)
	}
	args = append(args, bounds.Limit)
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("failed to list logical-change mappings queue=%q: %w", s.queue, err)
	}
	defer rows.Close()
	result = make([]entity.ChangeRequest, 0)
	for rows.Next() {
		var mapping entity.ChangeRequest
		if err := rows.Scan(&mapping.Queue, &mapping.ChangeURI, &mapping.ChangeVersion, &mapping.ReceivedAtMs, &mapping.RequestID); err != nil {
			return nil, fmt.Errorf("failed to scan logical-change mapping: %w", err)
		}
		result = append(result, mapping)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to iterate logical-change mappings: %w", err)
	}
	return result, nil
}
