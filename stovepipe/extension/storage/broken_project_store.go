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

//go:generate mockgen -source=broken_project_store.go -destination=mock/broken_project_store_mock.go -package=mock

import (
	"context"

	"github.com/uber/submitqueue/stovepipe/entity"
)

// BrokenProjectRange bounds a primary-key scan within the store's queue.
type BrokenProjectRange struct {
	// AfterProject excludes this project and earlier keys in bytewise order; empty starts the range.
	AfterProject string
	// Limit is the positive maximum number of entries to return.
	Limit int
}

// BrokenProjectStore retains queue-scoped broken-period references keyed by project.
// Entries are derived lookups; readers must validate them against project summaries.
type BrokenProjectStore interface {
	// Create returns ErrAlreadyExists if the project key already exists.
	Create(ctx context.Context, entry entity.BrokenProject) error

	// Get returns ErrNotFound when the project has no broken-period reference.
	Get(ctx context.Context, project string) (entity.BrokenProject, error)

	// Replace changes the opening only when it matches expectedFirstBrokenRequestID.
	// It returns false for a missing key, a mismatch, or an unchanged opening.
	Replace(ctx context.Context, entry entity.BrokenProject, expectedFirstBrokenRequestID string) (bool, error)

	// Delete removes the entry only when its opening matches entry.FirstBrokenRequestID.
	// It returns false for a missing key or a different opening.
	Delete(ctx context.Context, entry entity.BrokenProject) (bool, error)

	// List returns at most Limit entries in bytewise project order.
	// Membership may change between reads; a cursor need not still exist.
	List(ctx context.Context, bounds BrokenProjectRange) ([]entity.BrokenProject, error)
}
