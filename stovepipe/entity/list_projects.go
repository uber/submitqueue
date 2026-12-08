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

// ListProjectsRequest selects tracked projects within one configured queue.
type ListProjectsRequest struct {
	// Queue identifies the configured queue.
	Queue string
	// PageSize bounds returned projects, from 1 to 200; zero selects 50.
	PageSize int32
	// PageToken is an opaque continuation bound to the queue and project order.
	PageToken string
}

// ListProjectsResult is a live page of latest recorded project summaries, including green projects.
type ListProjectsResult struct {
	// Projects contains summaries in ascending bytewise project order.
	Projects []ProjectSummary
	// NextPageToken continues after the last returned project; empty when exhausted.
	NextPageToken string
}
