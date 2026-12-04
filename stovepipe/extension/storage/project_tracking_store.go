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

//go:generate mockgen -source=project_tracking_store.go -destination=mock/project_tracking_store_mock.go -package=mock

import (
	"context"

	"github.com/uber/submitqueue/stovepipe/entity"
)

// ProjectTrackingStore retains one operational project-tracking checkpoint per queue.
// Completed and abandoned checkpoints remain available to reject stale requests.
type ProjectTrackingStore interface {
	// Get returns ErrNotFound before the queue has a checkpoint.
	Get(ctx context.Context) (entity.ProjectTrackingState, error)

	// Create returns ErrAlreadyExists when the queue already has a checkpoint.
	Create(ctx context.Context, state entity.ProjectTrackingState) error

	// Update replaces the checkpoint at oldVersion with the supplied newVersion.
	// A missing checkpoint or stale guard returns ErrVersionMismatch.
	Update(ctx context.Context, state entity.ProjectTrackingState, oldVersion, newVersion int32) error
}
