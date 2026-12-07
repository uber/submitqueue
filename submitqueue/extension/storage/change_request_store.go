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

//go:generate mockgen -source=change_request_store.go -destination=mock/change_request_store_mock.go -package=mock

import (
	"context"

	"github.com/uber/submitqueue/submitqueue/entity"
)

// ChangeRequestRange selects one primary-key prefix and a descending receipt range.
type ChangeRequestRange struct {
	// ChangeURI is the exact canonical logical-change identity.
	ChangeURI string
	// ChangeVersion selects an exact version, or the all-versions keyspace when empty.
	ChangeVersion string
	// ReceivedBeforeMs is the positive exclusive receipt-time upper bound.
	ReceivedBeforeMs int64
	// Before is the exclusive receipt tuple; zero starts the prefix.
	Before RequestReceiptCursor
	// Limit is the positive maximum number of mappings to return.
	Limit int
}

// ChangeRequestStore retains immutable request keys for one logical change and queue.
type ChangeRequestStore interface {
	// Create rejects queue mismatches and invalid key fields; duplicate keys return ErrAlreadyExists.
	Create(ctx context.Context, mapping entity.ChangeRequest) error
	// List reads one key prefix newest first, then bytewise request ID descending.
	List(ctx context.Context, bounds ChangeRequestRange) ([]entity.ChangeRequest, error)
}
