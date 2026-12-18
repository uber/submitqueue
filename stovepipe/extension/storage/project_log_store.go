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

//go:generate mockgen -source=project_log_store.go -destination=mock/project_log_store_mock.go -package=mock

import (
	"context"

	"github.com/uber/submitqueue/stovepipe/entity"
)

// ProjectLogRange selects observations within one request in bytewise project order.
type ProjectLogRange struct {
	// AfterProject is an exclusive cursor; empty starts the request's project range.
	AfterProject string
	// Limit is the positive maximum number of observations to return.
	Limit int
}

// ProjectLogStore retains immutable project-degree observations within the bound queue.
// Project and request identify an observation independently of request retention.
type ProjectLogStore interface {
	// Create returns ErrAlreadyExists for a previously recorded occurrence.
	// Duplicate creates never replace the retained timestamp or payload.
	Create(ctx context.Context, log entity.ProjectLog) error

	// Get returns ErrNotFound when the occurrence has not been recorded.
	Get(ctx context.Context, project string, requestID int64) (entity.ProjectLog, error)

	// List returns one request's retained observations within bounds.
	// No matches returns an empty slice. Reads across calls are not a snapshot.
	List(ctx context.Context, requestID int64, bounds ProjectLogRange) ([]entity.ProjectLog, error)
}
