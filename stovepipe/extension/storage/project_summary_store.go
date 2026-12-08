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

//go:generate mockgen -source=project_summary_store.go -destination=mock/project_summary_store_mock.go -package=mock

import (
	"context"

	"github.com/uber/submitqueue/stovepipe/entity"
)

// ProjectSummaryRange bounds a primary-key scan within the store's queue.
type ProjectSummaryRange struct {
	// AfterProject excludes this project and earlier keys in bytewise order; empty starts the range.
	AfterProject string
	// Limit is the positive maximum number of summaries to return.
	Limit int
}

// ProjectSummaryStore retains queue-scoped project state, including initially green results.
// Callers enforce source-request ordering; versions only guard concurrent replacements.
type ProjectSummaryStore interface {
	// Create returns ErrAlreadyExists if the project has a summary.
	Create(ctx context.Context, summary entity.ProjectSummary) error

	// Get returns ErrNotFound when the project has no summary.
	Get(ctx context.Context, project string) (entity.ProjectSummary, error)

	// Update replaces the summary at oldVersion with newVersion, without computing versions.
	// A missing key or stale guard returns ErrVersionMismatch.
	Update(ctx context.Context, summary entity.ProjectSummary, oldVersion, newVersion int32) error

	// List returns at most Limit summaries in bytewise project order, including green projects.
	// Membership and state may change between reads; a cursor need not still exist.
	List(ctx context.Context, bounds ProjectSummaryRange) ([]entity.ProjectSummary, error)
}
