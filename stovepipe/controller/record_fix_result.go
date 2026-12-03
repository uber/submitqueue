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

package controller

//go:generate mockgen -source=record_fix_result.go -destination=mock/record_fix_result_mock.go -package=mock

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"unicode/utf8"

	"github.com/uber/submitqueue/platform/consumer"
	"github.com/uber/submitqueue/stovepipe/controller/fixreconcile"
	"github.com/uber/submitqueue/stovepipe/entity"
	"github.com/uber/submitqueue/stovepipe/extension/storage"
)

const maxFixResultBytes = 256 * 1024

// RecordFixResultController records a result independently of submission persistence.
type RecordFixResultController interface {
	RecordFixResult(context.Context, entity.FixResult) error
}

type recordFixResultController struct {
	stores   storage.Factory
	registry consumer.TopicRegistry
	queues   map[string]struct{}
}

// NewRecordFixResultController restricts result writes to configured queues.
func NewRecordFixResultController(stores storage.Factory, configuredQueues []string, registry consumer.TopicRegistry) RecordFixResultController {
	queues := make(map[string]struct{}, len(configuredQueues))
	for _, queue := range configuredQueues {
		queues[queue] = struct{}{}
	}
	return &recordFixResultController{stores: stores, queues: queues, registry: registry}
}

func (c *recordFixResultController) RecordFixResult(ctx context.Context, result entity.FixResult) error {
	if result.Queue == "" || len(result.Queue) > 255 {
		return fmt.Errorf("queue must be nonempty and at most 255 bytes: %w", ErrInvalidRequest)
	}
	if _, ok := c.queues[result.Queue]; !ok {
		return fmt.Errorf("queue %q is not configured: %w", result.Queue, ErrInvalidRequest)
	}
	if result.ExecutorID == "" || len(result.ExecutorID) > 128 || result.FixID == "" || len(result.FixID) > 255 {
		return fmt.Errorf("executor and fix IDs must be nonempty and at most 128 and 255 bytes respectively: %w", ErrInvalidRequest)
	}
	if len(result.ResultJSON) > maxFixResultBytes {
		return fmt.Errorf("result JSON exceeds %d bytes: %w", maxFixResultBytes, ErrInvalidRequest)
	}
	payload := bytes.TrimSpace(result.ResultJSON)
	var compact bytes.Buffer
	if len(payload) == 0 || payload[0] != '{' || !utf8.Valid(payload) || json.Compact(&compact, result.ResultJSON) != nil {
		return fmt.Errorf("result must be a JSON object: %w", ErrInvalidRequest)
	}
	result.ResultJSON = compact.Bytes()
	queueStore, err := c.stores.For(storage.Config{QueueName: result.Queue})
	if err != nil {
		return fmt.Errorf("resolve fix result storage: %w", err)
	}
	store := queueStore.GetFixResultStore()
	if err := store.Create(ctx, result); err != nil {
		if !errors.Is(err, storage.ErrAlreadyExists) {
			return err
		}
		current, err := store.Get(ctx, result.ExecutorID, result.FixID)
		if err != nil {
			return err
		}
		if !bytes.Equal(current.ResultJSON, result.ResultJSON) {
			return fmt.Errorf("different result already recorded for executor %q fix %q: %w", result.ExecutorID, result.FixID, storage.ErrAlreadyExists)
		}
	}
	if err := fixreconcile.Schedule(ctx, c.registry, result.Queue, result.ExecutorID, result.FixID); err != nil {
		return fmt.Errorf("enqueue fix reconciliation: %w", err)
	}
	return nil
}
