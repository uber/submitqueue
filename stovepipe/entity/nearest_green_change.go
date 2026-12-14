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

// NearestGreenChangeRequest identifies a change and project in a queue.
type NearestGreenChangeRequest struct {
	// Queue names the ordered repository ref.
	Queue string
	// ChangeURI is the immutable change URI used as the inclusive lower bound.
	// It need not have been validated.
	ChangeURI string
	// Project is the stable project identifier used by validation facts.
	Project string
}

// NearestGreenChangeResult identifies the first matching validated head, if any.
type NearestGreenChangeResult struct {
	// ChangeURI identifies the first matching indexed change; empty when there is no match.
	ChangeURI string
	// RequestID is the validation request for ChangeURI; empty when there is no match.
	RequestID string
}
