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

//go:generate mockgen -source=fix_summary_store.go -destination=mock/fix_summary_store_mock.go -package=mock

import (
	"context"

	"github.com/uber/submitqueue/stovepipe/entity"
)

// FixSummaryRange bounds a scan within one request's primary-key prefix.
type FixSummaryRange struct {
	// AfterExecutorID and AfterFixID form the exclusive cursor. Both empty starts the scan.
	AfterExecutorID string
	AfterFixID      string
	// Limit is the positive maximum number of rows to return.
	Limit int
}

// FixSummaryStore persists request-scoped fix milestones in its bound queue.
type FixSummaryStore interface {
	// Get returns one projection by its request and fix identity.
	Get(ctx context.Context, requestID int64, executorID, fixID string) (entity.FixSummary, error)
	// List returns at most Limit projections in ascending bytewise executor/fix order.
	List(ctx context.Context, requestID int64, bounds FixSummaryRange) ([]entity.FixSummary, error)
	// Create inserts a new projection or returns ErrAlreadyExists.
	Create(ctx context.Context, summary entity.FixSummary) error
	// Update replaces a projection if its stored version equals oldVersion.
	Update(ctx context.Context, summary entity.FixSummary, oldVersion, newVersion int32) error
}
