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

// ProjectLogByAcceptance is an immutable acceptance-ordered entry identifying a request with project observations.
type ProjectLogByAcceptance struct {
	// Project selects one project; empty means the request has at least one project observation.
	Project string
	// AcceptedAtMs is the source request's original positive acceptance timestamp in Unix milliseconds.
	AcceptedAtMs int64
	// RequestID is the canonical decimal source request ID and breaks acceptance-time ties bytewise.
	RequestID string
}
