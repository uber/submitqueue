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

//go:generate mockgen -source=issue_log_by_acceptance_store.go -destination=mock/issue_log_by_acceptance_store_mock.go -package=mock

import (
	"context"

	"github.com/uber/submitqueue/stovepipe/entity"
)

// IssueLogByAcceptanceStore retains acceptance-ordered entries identifying requests with issue updates.
// Empty task/unit keys identify requests with any issue updates in the bound queue.
// A nonempty task and exact unit identify requests with updates to that issue.
type IssueLogByAcceptanceStore interface {
	// Create returns ErrAlreadyExists for an existing complete key without replacing it.
	// Empty task requires empty unit. Request identity and acceptance time must remain fixed on replay.
	// Each call writes only the supplied entry, not the corresponding entry with different task/unit keys.
	Create(context.Context, entity.IssueLogByAcceptance) error

	// List returns entries for requests with any issue updates, using only empty task/unit keys.
	// Results follow descending acceptance time and bytewise request ID within bounds; empty means no matches.
	List(ctx context.Context, bounds RequestAcceptanceRange) ([]entity.IssueLogByAcceptance, error)

	// ListByIssue requires a nonempty task; an empty unit selects that task's task-wide issue.
	// Results follow descending acceptance time and bytewise request ID within bounds; empty means no matches.
	ListByIssue(ctx context.Context, taskID, unitID string, bounds RequestAcceptanceRange) ([]entity.IssueLogByAcceptance, error)
}
