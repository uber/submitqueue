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

// ProjectLogStore retains immutable project-degree observations within the bound queue.
// Project and request identify an observation independently of request retention.
type ProjectLogStore interface {
	// Create returns ErrAlreadyExists for a previously recorded occurrence.
	// Duplicate creates never replace the retained timestamp or payload.
	Create(ctx context.Context, log entity.ProjectLog) error

	// Get returns ErrNotFound when the occurrence has not been recorded.
	Get(ctx context.Context, project, requestID string) (entity.ProjectLog, error)
}
