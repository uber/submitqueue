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

//go:generate mockgen -source=review_request_store.go -destination=mock/review_request_store_mock.go -package=mock

import (
	"context"

	"github.com/uber/submitqueue/platform/base/change"

	"github.com/uber/submitqueue/submitqueue/entity"
)

// ReviewRequestQuery specifies review identity filters, receipt bounds, and a result limit.
type ReviewRequestQuery struct {
	// ReviewURI is the provider-scoped review identity.
	ReviewURI change.ReviewURI
	// ChangeURI is the exact original Change URI; empty selects review-level associations.
	ChangeURI string
	// ReceivedBeforeMs is the positive exclusive receipt-time upper bound in Unix milliseconds.
	ReceivedBeforeMs int64
	// Before is the exclusive receipt cursor, whose timestamp is in Unix milliseconds; zero starts the prefix.
	Before RequestReceiptCursor
	// Limit is the positive maximum number of mappings to return.
	Limit int
}

// ReviewRequestStore retains immutable request keys for one review and queue.
type ReviewRequestStore interface {
	// Create rejects queue mismatches and invalid key fields; duplicate keys return ErrAlreadyExists.
	Create(ctx context.Context, mapping entity.ReviewRequest) error
	// List reads one key prefix newest first, then bytewise request ID descending.
	List(ctx context.Context, bounds ReviewRequestQuery) ([]entity.ReviewRequest, error)
}
