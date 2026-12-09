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

package storage

//go:generate mockgen -source=batch_dependency_projection_store.go -destination=mock/batch_dependency_projection_store_mock.go -package=mock

import (
	"context"

	"github.com/uber/submitqueue/submitqueue/entity"
)

// BatchDependencyProjectionStore retains a queue-scoped batch's causal floor.
// Records have no freshness TTL: expiry must not resurrect older evidence.
type BatchDependencyProjectionStore interface {
	// Get returns the batch-keyed snapshot, or ErrNotFound.
	Get(context.Context, string) (entity.BatchDependencyProjection, error)
	// Create stores the first snapshot; a duplicate key returns ErrAlreadyExists.
	Create(context.Context, entity.BatchDependencyProjection) error
	// Update conditionally replaces the snapshot. Version is ignored; oldVersion
	// guards the write and newVersion is stored, without arithmetic in the backend.
	Update(ctx context.Context, snapshot entity.BatchDependencyProjection, oldVersion, newVersion int32) error
}
