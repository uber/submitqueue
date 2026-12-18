// Copyright (c) 2025 Uber Technologies, Inc.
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
	"github.com/uber/submitqueue/platform/base/change"
	"github.com/uber/submitqueue/platform/metrics"
	"github.com/uber/submitqueue/submitqueue/entity"
	"github.com/uber/submitqueue/submitqueue/extension/storage"
)

const listExactChangeMappingsQuery = `
 SELECT queue, review_uri, change_uri, received_at_ms, request_id
 FROM change_uri_request_mapping
 WHERE queue = ? AND review_uri = ? AND change_uri = ?
 ORDER BY received_at_ms DESC, request_id DESC LIMIT ?`

const listExactChangeMappingsBeforeQuery = `
 SELECT queue, review_uri, change_uri, received_at_ms, request_id
 FROM change_uri_request_mapping
 WHERE queue = ? AND review_uri = ? AND change_uri = ?
 AND (received_at_ms < ? OR (received_at_ms = ? AND request_id < ?))
 ORDER BY received_at_ms DESC, request_id DESC LIMIT ?`

type requestURIStore struct {
	db    *sql.DB
	scope tally.Scope
	queue string
}

// NewRequestURIStore creates a MySQL-backed, queue-scoped change membership store.
func NewRequestURIStore(db *sql.DB, scope tally.Scope, queue string) storage.RequestURIStore {
	return &requestURIStore{db: db, scope: scope, queue: queue}
}

func (s *requestURIStore) Create(ctx context.Context, mapping entity.RequestURI) (retErr error) {
	op := metrics.Begin(s.scope, "create", metrics.StorageLatencyBuckets)
	defer func() { storage.CompleteCreateMetricsOp(op, retErr) }()
	if mapping.Queue != s.queue {
		return fmt.Errorf("request URI queue %q does not match bound queue %q", mapping.Queue, s.queue)
	}
	if err := entity.ValidateRequestURILengths(mapping.ReviewURI, mapping.ChangeURI); err != nil {
		return err
	}
	if mapping.ReceivedAtMs <= 0 || mapping.RequestID == "" {
		return fmt.Errorf("request URI mapping requires a positive receipt and nonempty request ID")
	}
	_, err := s.db.ExecContext(ctx, `INSERT INTO change_uri_request_mapping (queue, review_uri, change_uri, received_at_ms, request_id) VALUES (?, ?, ?, ?, ?)`, mapping.Queue, mapping.ReviewURI, mapping.ChangeURI, mapping.ReceivedAtMs, mapping.RequestID)
	if err != nil {
		var mysqlErr *mysql.MySQLError
		if errors.As(err, &mysqlErr) && mysqlErr.Number == mysqlErrDuplicateEntry {
			return fmt.Errorf("request URI mapping request_id=%s: %w", mapping.RequestID, storage.ErrAlreadyExists)
		}
		return fmt.Errorf("failed to insert request URI mapping request_id=%s: %w", mapping.RequestID, err)
	}
	return nil
}

func (s *requestURIStore) ListByChangeURI(ctx context.Context, reviewURI change.ReviewURI, changeURI string, before storage.RequestReceiptCursor, limit int) (ret []entity.RequestURI, retErr error) {
	op := metrics.Begin(s.scope, "list_by_uri", metrics.StorageLatencyBuckets)
	defer func() { storage.CompleteReadMetricsOp(op, retErr) }()
	if err := entity.ValidateRequestURILengths(reviewURI, changeURI); err != nil {
		return nil, err
	}
	if limit <= 0 || limit > storage.MaxRequestURIMappings {
		return nil, fmt.Errorf("URI mapping limit must be 1..%d", storage.MaxRequestURIMappings)
	}
	if before.ReceivedAtMs < 0 || (before.ReceivedAtMs == 0) != (before.RequestID == "") {
		return nil, fmt.Errorf("URI mapping cursor requires both positive receipt and nonempty request ID")
	}
	var rows *sql.Rows
	var err error
	if before.ReceivedAtMs == 0 {
		rows, err = s.db.QueryContext(ctx, listExactChangeMappingsQuery, s.queue, reviewURI, changeURI, limit)
	} else {
		rows, err = s.db.QueryContext(ctx, listExactChangeMappingsBeforeQuery, s.queue, reviewURI, changeURI, before.ReceivedAtMs, before.ReceivedAtMs, before.RequestID, limit)
	}
	if err != nil {
		return nil, fmt.Errorf("failed to list URI mappings queue=%s: %w", s.queue, err)
	}
	defer rows.Close()
	mappings := make([]entity.RequestURI, 0)
	for rows.Next() {
		var mapping entity.RequestURI
		if err := rows.Scan(&mapping.Queue, &mapping.ReviewURI, &mapping.ChangeURI, &mapping.ReceivedAtMs, &mapping.RequestID); err != nil {
			return nil, fmt.Errorf("scan URI mapping: %w", err)
		}
		mappings = append(mappings, mapping)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate URI mappings: %w", err)
	}
	return mappings, nil
}
