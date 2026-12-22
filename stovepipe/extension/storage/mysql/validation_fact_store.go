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
	"strings"

	"github.com/uber-go/tally"
	"github.com/uber/submitqueue/platform/metrics"
	"github.com/uber/submitqueue/stovepipe/entity"
	"github.com/uber/submitqueue/stovepipe/extension/storage"
)

const validationFactBatchSize = 200

type validationFactStore struct {
	db    *sql.DB
	scope tally.Scope
	// queue is the queue name this store instance is bound to; every read and
	// write is scoped to it.
	queue string
}

// NewValidationFactStore creates a new MySQL-backed ValidationFactStore.
func NewValidationFactStore(db *sql.DB, scope tally.Scope, queue string) storage.ValidationFactStore {
	return &validationFactStore{db: db, scope: scope, queue: queue}
}

// Create writes one immutable fact for the bound queue. Returns ErrAlreadyExists if the
// queue already holds a fact for the (uri, project) pair.
func (v *validationFactStore) Create(ctx context.Context, fact entity.ValidationFact) (retErr error) {
	op := metrics.Begin(v.scope, "create", metrics.StorageLatencyBuckets)
	defer func() { op.Complete(retErr) }()

	if err := entity.ValidateRequestID(fact.RequestID); err != nil {
		return err
	}

	queue := v.queue
	_, err := v.db.ExecContext(ctx,
		`INSERT INTO validation_fact (queue, uri, project, project_type, degree, request_id, created_at)
		 VALUES (?, ?, ?, ?, ?, ?, ?)`,
		queue,
		fact.URI,
		fact.Project,
		fact.ProjectType,
		fact.Degree,
		fact.RequestID,
		fact.CreatedAt,
	)
	if err != nil {
		if isDuplicateEntry(err) {
			return fmt.Errorf("validation_fact queue=%s uri=%s project=%s: %w", queue, fact.URI, fact.Project, storage.ErrAlreadyExists)
		}
		return fmt.Errorf("failed to insert validation fact queue=%s uri=%s project=%s: %w", queue, fact.URI, fact.Project, err)
	}

	return nil
}

func (v *validationFactStore) CreateBatch(ctx context.Context, facts []entity.ValidationFact) (retErr error) {
	op := metrics.Begin(v.scope, "create_batch", metrics.StorageLatencyBuckets)
	defer func() { op.Complete(retErr) }()

	for start := 0; start < len(facts); start += validationFactBatchSize {
		end := min(start+validationFactBatchSize, len(facts))
		batch := facts[start:end]
		values := make([]string, 0, len(batch))
		args := make([]any, 0, len(batch)*7)
		for _, fact := range batch {
			if err := entity.ValidateRequestID(fact.RequestID); err != nil {
				return err
			}
			values = append(values, "(?, ?, ?, ?, ?, ?, ?)")
			args = append(args, v.queue, fact.URI, fact.Project, fact.ProjectType, fact.Degree, fact.RequestID, fact.CreatedAt)
		}
		_, err := v.db.ExecContext(ctx,
			`INSERT INTO validation_fact (queue, uri, project, project_type, degree, request_id, created_at) VALUES `+
				strings.Join(values, ", ")+` ON DUPLICATE KEY UPDATE created_at = validation_fact.created_at`, args...)
		if err != nil {
			return fmt.Errorf("failed to insert validation fact batch queue=%s: %w", v.queue, err)
		}
	}
	return nil
}

// Get returns the bound queue's fact for uri and project. Returns ErrNotFound if absent.
func (v *validationFactStore) Get(ctx context.Context, uri, project string) (ret entity.ValidationFact, retErr error) {
	op := metrics.Begin(v.scope, "get", metrics.StorageLatencyBuckets)
	defer func() { op.Complete(retErr) }()

	queue := v.queue
	var fact entity.ValidationFact
	err := v.db.QueryRowContext(ctx,
		"SELECT uri, project, project_type, degree, request_id, created_at FROM validation_fact WHERE queue = ? AND uri = ? AND project = ?",
		queue, uri, project,
	).Scan(
		&fact.URI,
		&fact.Project,
		&fact.ProjectType,
		&fact.Degree,
		&fact.RequestID,
		&fact.CreatedAt,
	)

	if errors.Is(err, sql.ErrNoRows) {
		return entity.ValidationFact{}, storage.WrapNotFound(err)
	}
	if err != nil {
		return entity.ValidationFact{}, fmt.Errorf("failed to get validation fact queue=%s uri=%s project=%s from the database: %w", queue, uri, project, err)
	}

	return fact, nil
}

func (v *validationFactStore) ListProjects(ctx context.Context, uri, afterProject string, limit int) (ret []entity.ValidationFact, retErr error) {
	op := metrics.Begin(v.scope, "list_projects", metrics.StorageLatencyBuckets)
	defer func() { op.Complete(retErr) }()

	if limit <= 0 {
		return nil, fmt.Errorf("validation fact list limit must be positive")
	}
	rows, err := v.db.QueryContext(ctx, `
		SELECT uri, project, project_type, degree, request_id, created_at FROM validation_fact
		WHERE queue = ? AND uri = ? AND project > ?
		ORDER BY project ASC LIMIT ?`,
		v.queue, uri, afterProject, limit,
	)
	if err != nil {
		return nil, fmt.Errorf("failed to list project facts queue=%s uri=%s: %w", v.queue, uri, err)
	}
	defer rows.Close()

	for rows.Next() {
		var fact entity.ValidationFact
		if err := rows.Scan(&fact.URI, &fact.Project, &fact.ProjectType, &fact.Degree, &fact.RequestID, &fact.CreatedAt); err != nil {
			return nil, fmt.Errorf("failed to scan project fact: %w", err)
		}
		ret = append(ret, fact)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to read project facts: %w", err)
	}
	return ret, nil
}
