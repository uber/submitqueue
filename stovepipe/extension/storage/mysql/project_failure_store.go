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

type projectFailureStore struct {
	db    *sql.DB
	scope tally.Scope
	queue string
}

func NewProjectFailureStore(db *sql.DB, scope tally.Scope, queue string) storage.ProjectFailureStore {
	return &projectFailureStore{db: db, scope: scope, queue: queue}
}

func (s *projectFailureStore) Create(ctx context.Context, entry entity.ProjectFailure) (retErr error) {
	op := metrics.Begin(s.scope, "create", metrics.StorageLatencyBuckets)
	defer func() { op.Complete(retErr) }()
	if err := validateProjectKey(s.queue, entry.Project); err != nil {
		return err
	}
	if entry.Project == "" || entry.URI == "" || len(entry.URI) > 1020 || entry.ObservedAtMs <= 0 {
		return fmt.Errorf("project failure requires a project, URI of at most 1020 bytes and positive timestamp")
	}
	if err := id.Validate(entry.RequestID); err != nil {
		return err
	}
	order, _ := strconv.ParseInt(entry.RequestID, 10, 64)
	_, err := s.db.ExecContext(ctx, `INSERT INTO project_failure (queue, project, request_order, uri, observed_at_ms) VALUES (?, ?, ?, ?, ?)`, s.queue, entry.Project, order, entry.URI, entry.ObservedAtMs)
	if isDuplicateEntry(err) {
		return storage.ErrAlreadyExists
	}
	if err != nil {
		return fmt.Errorf("create project failure: %w", err)
	}
	return nil
}

func (s *projectFailureStore) List(ctx context.Context, project, afterRequestID string, limit int) (entries []entity.ProjectFailure, retErr error) {
	op := metrics.Begin(s.scope, "list", metrics.StorageLatencyBuckets)
	defer func() { op.Complete(retErr) }()
	if err := validateProjectKey(s.queue, project); err != nil {
		return nil, err
	}
	if project == "" || limit <= 0 {
		return nil, fmt.Errorf("project failure range requires a project and positive limit")
	}
	var after int64
	if afterRequestID != "" {
		if err := id.Validate(afterRequestID); err != nil {
			return nil, err
		}
		after, _ = strconv.ParseInt(afterRequestID, 10, 64)
	}
	rows, err := s.db.QueryContext(ctx, `SELECT request_order, uri, observed_at_ms FROM project_failure WHERE queue = ? AND project = ? AND request_order > ? ORDER BY request_order ASC LIMIT ?`, s.queue, project, after, limit)
	if err != nil {
		return nil, fmt.Errorf("list project failures: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		entry := entity.ProjectFailure{Project: project}
		if err := rows.Scan(&entry.RequestID, &entry.URI, &entry.ObservedAtMs); err != nil {
			return nil, fmt.Errorf("scan project failure: %w", err)
		}
		entries = append(entries, entry)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read project failures: %w", err)
	}
	return entries, nil
}

var _ storage.ProjectFailureStore = (*projectFailureStore)(nil)
