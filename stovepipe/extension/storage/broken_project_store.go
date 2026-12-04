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

// BrokenProjectRange bounds an ascending (numeric request order, project) key scan.
type BrokenProjectRange struct {
	// AfterRequestID excludes this request and all older requests; empty starts the range.
	AfterRequestID string
	// After is an exclusive continuation cursor; its zero value starts at the lower bound.
	After entity.BrokenProject
	// Limit is the positive maximum number of entries to return.
	Limit int
}

// BrokenProjectStore holds derived references ordered by broken source request.
// Readers verify each candidate against its summary and the queue's last-green bookmark.
type BrokenProjectStore interface {
	// Create leaves an existing key unchanged and returns ErrAlreadyExists.
	Create(context.Context, entity.BrokenProject) error
	// Delete removes only the exact request/project key; a missing key is a no-op.
	Delete(context.Context, entity.BrokenProject) error
	// List returns a full bounded page unless the key range is exhausted.
	// Continuation cursors need not still exist in the store.
	List(context.Context, BrokenProjectRange) ([]entity.BrokenProject, error)
}
