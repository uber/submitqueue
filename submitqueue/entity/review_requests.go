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

package entity

import "github.com/uber/submitqueue/platform/base/change"

// ListReviewRequestsRequest selects one bounded review history page.
type ListReviewRequestsRequest struct {
	// Queue is the exact queue to search.
	Queue string
	// ReviewURI is the provider-scoped review identity.
	ReviewURI change.ReviewURI
	// ChangeURI optionally restricts results to one exact submitted Change URI, including decorations.
	ChangeURI string
	// PageSize is the maximum results; zero uses the server default.
	PageSize int32
	// PageToken is an opaque continuation bound to the queue, review and exact Change URI.
	PageToken string
}

// ListReviewRequestsResult is a page of indexed public request summaries.
type ListReviewRequestsResult struct {
	// Requests are ordered by receipt time descending, then bytewise request ID descending.
	Requests []RequestSummary
	// NextPageToken resumes the same bounded traversal; empty means its index range is exhausted.
	NextPageToken string
	// IndexedOnly means unindexed retained requests may be missing, even from an empty page.
	IndexedOnly bool
}
