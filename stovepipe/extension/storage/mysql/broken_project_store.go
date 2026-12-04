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
	"strconv"

	"github.com/uber-go/tally"
	"github.com/uber/submitqueue/platform/base/id"
	"github.com/uber/submitqueue/platform/metrics"
	"github.com/uber/submitqueue/stovepipe/entity"
	"github.com/uber/submitqueue/stovepipe/extension/storage"
)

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
	order, err := s.requestOrder(entry)
	if err != nil {
		return err
	}
	_, err = s.db.ExecContext(ctx, `INSERT INTO broken_project (queue, request_order, project) VALUES (?, ?, ?)`, s.queue, order, entry.Project)
	if isDuplicateEntry(err) {
		return storage.ErrAlreadyExists
	}
	if err != nil {
		return fmt.Errorf("create broken project: %w", err)
	}
	return nil
}

func (s *brokenProjectStore) Delete(ctx context.Context, entry entity.BrokenProject) (retErr error) {
	op := metrics.Begin(s.scope, "delete", metrics.StorageLatencyBuckets)
	defer func() { op.Complete(retErr) }()
	order, err := s.requestOrder(entry)
	if err != nil {
		return err
	}
	_, err = s.db.ExecContext(ctx, `DELETE FROM broken_project WHERE queue = ? AND request_order = ? AND project = ?`, s.queue, order, entry.Project)
	if err != nil {
		return fmt.Errorf("delete broken project: %w", err)
	}
	return nil
}

func (s *brokenProjectStore) List(ctx context.Context, bounds storage.BrokenProjectRange) (entries []entity.BrokenProject, retErr error) {
	op := metrics.Begin(s.scope, "list", metrics.StorageLatencyBuckets)
	defer func() { op.Complete(retErr) }()
	if err := validateProjectKey(s.queue, ""); err != nil {
		return nil, err
	}
	if bounds.Limit <= 0 {
		return nil, fmt.Errorf("broken-project range requires a positive limit")
	}
	var lower int64
	if bounds.AfterRequestID != "" {
		if err := id.Validate(bounds.AfterRequestID); err != nil {
			return nil, err
		}
		lower, _ = strconv.ParseInt(bounds.AfterRequestID, 10, 64)
	}
	query := `SELECT request_order, project FROM broken_project WHERE queue = ? AND request_order > ? ORDER BY request_order ASC, project ASC LIMIT ?`
	args := []any{s.queue, lower, bounds.Limit}
	if bounds.After != (entity.BrokenProject{}) {
		cursor, err := s.requestOrder(bounds.After)
		if err != nil {
			return nil, err
		}
		if cursor <= lower {
			return nil, fmt.Errorf("broken-project cursor must follow the request lower bound")
		}
		query = `SELECT request_order, project FROM broken_project WHERE queue = ? AND request_order > ? AND (request_order > ? OR (request_order = ? AND project > ?)) ORDER BY request_order ASC, project ASC LIMIT ?`
		args = []any{s.queue, lower, cursor, cursor, bounds.After.Project, bounds.Limit}
	}
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list broken projects: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var entry entity.BrokenProject
		if err := rows.Scan(&entry.RequestID, &entry.Project); err != nil {
			return nil, fmt.Errorf("scan broken project: %w", err)
		}
		entries = append(entries, entry)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read broken projects: %w", err)
	}
	return entries, nil
}

func (s *brokenProjectStore) requestOrder(entry entity.BrokenProject) (int64, error) {
	if err := validateProjectKey(s.queue, entry.Project); err != nil {
		return 0, err
	}
	if entry.Project == "" {
		return 0, fmt.Errorf("broken-project key requires a project")
	}
	if err := id.Validate(entry.RequestID); err != nil {
		return 0, err
	}
	order, _ := strconv.ParseInt(entry.RequestID, 10, 64)
	return order, nil
}

var _ storage.BrokenProjectStore = (*brokenProjectStore)(nil)
