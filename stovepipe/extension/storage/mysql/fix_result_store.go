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

	"github.com/uber/submitqueue/stovepipe/entity"
	"github.com/uber/submitqueue/stovepipe/extension/storage"
)

type fixResultStore struct {
	db    *sql.DB
	queue string
}

func (s *fixResultStore) Create(ctx context.Context, result entity.FixResult) error {
	if result.Queue != s.queue {
		return fmt.Errorf("fix result queue %q does not match store queue %q", result.Queue, s.queue)
	}
	_, err := s.db.ExecContext(ctx, `INSERT INTO fix_result (queue, executor_id, fix_id, result_json) VALUES (?, ?, ?, ?)`,
		s.queue, result.ExecutorID, result.FixID, []byte(result.ResultJSON))
	if isDuplicateEntry(err) {
		return storage.ErrAlreadyExists
	}
	if err != nil {
		return fmt.Errorf("create fix result: %w", err)
	}
	return nil
}

func (s *fixResultStore) Get(ctx context.Context, executorID, fixID string) (entity.FixResult, error) {
	result := entity.FixResult{Queue: s.queue, ExecutorID: executorID, FixID: fixID}
	var payload []byte
	err := s.db.QueryRowContext(ctx, `SELECT result_json FROM fix_result WHERE queue=? AND executor_id=? AND fix_id=?`,
		s.queue, executorID, fixID).Scan(&payload)
	if errors.Is(err, sql.ErrNoRows) {
		return entity.FixResult{}, storage.WrapNotFound(err)
	}
	if err != nil {
		return entity.FixResult{}, fmt.Errorf("read fix result: %w", err)
	}
	result.ResultJSON = payload
	return result, nil
}
