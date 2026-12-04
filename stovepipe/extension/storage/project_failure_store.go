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

//go:generate mockgen -source=project_failure_store.go -destination=mock/project_failure_store_mock.go -package=mock

import (
	"context"

	"github.com/uber/submitqueue/stovepipe/entity"
)

// ProjectFailureStore retains immutable references to broken project facts.
type ProjectFailureStore interface {
	// Create leaves an existing source key unchanged and returns ErrAlreadyExists.
	Create(context.Context, entity.ProjectFailure) error
	// List scans one project's numeric request-key range in ascending order.
	// afterRequestID is exclusive; empty starts the range. limit must be positive.
	List(ctx context.Context, project, afterRequestID string, limit int) ([]entity.ProjectFailure, error)
}
