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

// ListBrokenProjectsRequest selects current broken projects within one queue.
type ListBrokenProjectsRequest struct {
	// Queue is the required configured queue containing the projects.
	Queue string
	// PageSize bounds returned projects, from 1 to 200; zero selects 50.
	PageSize int32
	// PageToken is an opaque continuation bound to the queue and project order.
	PageToken string
}

// ListBrokenProjectsResult is a bounded page of current broken project summaries.
type ListBrokenProjectsResult struct {
	// Projects contains matching summaries in ascending bytewise project order.
	Projects []ProjectSummary
	// NextPageToken continues after the last examined index entry, including skipped references.
	// Empty means no further index entry was observed, not that the queue is healthy.
	NextPageToken string
}
