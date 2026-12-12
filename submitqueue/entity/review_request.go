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

// ReviewRequest is one immutable review lookup key in a queue.
type ReviewRequest struct {
	// Queue is the queue-scoped identity of the request.
	Queue string
	// ReviewURI is the provider-scoped review identity.
	ReviewURI change.ReviewURI
	// ChangeURI selects an exact submitted Change URI; empty includes all indexed submissions.
	ChangeURI string
	// ReceivedAtMs is the positive immutable receipt time in Unix milliseconds.
	ReceivedAtMs int64
	// RequestID is the opaque request identity within Queue.
	RequestID string
}
