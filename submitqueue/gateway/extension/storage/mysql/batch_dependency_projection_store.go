// Copyright (c) 2026 Uber Technologies, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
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
	"encoding/json"
	"errors"
	"fmt"

	"github.com/go-sql-driver/mysql"
	"github.com/uber-go/tally"
	"github.com/uber/submitqueue/platform/metrics"
	"github.com/uber/submitqueue/submitqueue/entity"
	"github.com/uber/submitqueue/submitqueue/extension/storage"
)

type batchDependencyProjectionStore struct {
	db    *sql.DB
	scope tally.Scope
	queue string
}

// NewBatchDependencyProjectionStore constructs the queue-bound causal read model.
func NewBatchDependencyProjectionStore(db *sql.DB, scope tally.Scope, queue string) storage.BatchDependencyProjectionStore {
	return &batchDependencyProjectionStore{db: db, scope: scope, queue: queue}
}

func (s *batchDependencyProjectionStore) Get(ctx context.Context, batchID string) (result entity.BatchDependencyProjection, retErr error) {
	op := metrics.Begin(s.scope, "get", metrics.StorageLatencyBuckets)
	defer func() { storage.CompleteReadMetricsOp(op, retErr) }()
	var payload []byte
	err := s.db.QueryRowContext(ctx, `SELECT snapshot, version FROM batch_dependency_projection WHERE queue = ? AND batch_id = ?`, s.queue, batchID).Scan(&payload, &result.Version)
	if errors.Is(err, sql.ErrNoRows) {
		return entity.BatchDependencyProjection{}, storage.WrapNotFound(err)
	}
	if err != nil {
		return result, fmt.Errorf("read dependency projection: %w", err)
	}
	var stored entity.BatchDependencyProjection
	if err := json.Unmarshal(payload, &stored); err != nil {
		return result, fmt.Errorf("decode dependency projection: %w", err)
	}
	stored.Version = result.Version
	if stored.Observation.Queue != s.queue || stored.Observation.BatchID != batchID {
		return result, fmt.Errorf("dependency projection identity mismatch")
	}
	return stored, nil
}

func (s *batchDependencyProjectionStore) Create(ctx context.Context, snapshot entity.BatchDependencyProjection) (retErr error) {
	op := metrics.Begin(s.scope, "create", metrics.StorageLatencyBuckets)
	defer func() { storage.CompleteCreateMetricsOp(op, retErr) }()
	payload, err := s.encode(snapshot)
	if err != nil {
		return err
	}
	_, err = s.db.ExecContext(ctx, `INSERT INTO batch_dependency_projection (queue, batch_id, snapshot, version) VALUES (?, ?, ?, ?)`, s.queue, snapshot.Observation.BatchID, payload, snapshot.Version)
	var duplicate *mysql.MySQLError
	if errors.As(err, &duplicate) && duplicate.Number == mysqlErrDuplicateEntry {
		return storage.ErrAlreadyExists
	}
	if err != nil {
		return fmt.Errorf("create dependency projection: %w", err)
	}
	return nil
}

func (s *batchDependencyProjectionStore) Update(ctx context.Context, snapshot entity.BatchDependencyProjection, oldVersion, newVersion int32) (retErr error) {
	op := metrics.Begin(s.scope, "update", metrics.StorageLatencyBuckets)
	defer func() { op.Complete(retErr) }()
	payload, err := s.encode(snapshot)
	if err != nil {
		return err
	}
	result, err := s.db.ExecContext(ctx, `UPDATE batch_dependency_projection SET snapshot = ?, version = ? WHERE queue = ? AND batch_id = ? AND version = ?`, payload, newVersion, s.queue, snapshot.Observation.BatchID, oldVersion)
	if err != nil {
		return fmt.Errorf("update dependency projection: %w", err)
	}
	count, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("dependency projection affected rows: %w", err)
	}
	if count != 1 {
		return storage.ErrVersionMismatch
	}
	return nil
}

func (s *batchDependencyProjectionStore) encode(snapshot entity.BatchDependencyProjection) ([]byte, error) {
	if snapshot.Observation.Queue != s.queue || snapshot.Observation.BatchID == "" {
		return nil, fmt.Errorf("dependency projection identity mismatch")
	}
	snapshot.Version = 0
	return json.Marshal(snapshot)
}
