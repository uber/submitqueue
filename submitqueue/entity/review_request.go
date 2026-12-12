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

// ReviewRequest is an immutable association between a code review and a request in one queue.
// A review is one proposed change across revisions, such as pull request 17 in a
// GitHub repository or revision D42 at a Phabricator instance. Its ReviewURI
// includes the provider instance and, where applicable, repository scope.
// A commit-only Git change identifies one exact commit, not a branch-wide review.
type ReviewRequest struct {
	// Queue is the queue containing RequestID.
	Queue string
	// ReviewURI is the provider-scoped review identity.
	ReviewURI change.ReviewURI
	// ChangeURI is the exact original Change URI; empty denotes a review-level association.
	ChangeURI string
	// ReceivedAtMs is the positive immutable receipt time in Unix milliseconds.
	ReceivedAtMs int64
	// RequestID is the opaque request identity within Queue.
	RequestID string
}
