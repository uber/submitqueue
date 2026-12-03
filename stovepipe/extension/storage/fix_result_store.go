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

package storage

//go:generate mockgen -source=fix_result_store.go -destination=mock/fix_result_store_mock.go -package=mock

import (
	"context"

	"github.com/uber/submitqueue/stovepipe/entity"
)

// FixResultStore retains immutable executor results within one queue.
type FixResultStore interface {
	// Create returns ErrAlreadyExists if the executor and fix ID already have a result.
	Create(context.Context, entity.FixResult) error
	// Get returns ErrNotFound when the key has no recorded result.
	Get(ctx context.Context, executorID, fixID string) (entity.FixResult, error)
	// GetReconciliation yields a zero snapshot for an existing result not yet checked.
	GetReconciliation(ctx context.Context, executorID, fixID string) (entity.FixReconciliation, error)
	// UpdateReconciliation replaces progress without changing the callback payload.
	UpdateReconciliation(ctx context.Context, executorID, fixID string, snapshot entity.FixReconciliation, oldVersion, newVersion int32) error
}
