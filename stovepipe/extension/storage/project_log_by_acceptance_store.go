// Copyright (c) 2026 Uber Technologies, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package storage

//go:generate mockgen -source=project_log_by_acceptance_store.go -destination=mock/project_log_by_acceptance_store_mock.go -package=mock

import (
	"context"

	"github.com/uber/submitqueue/stovepipe/entity"
)

// ProjectLogByAcceptanceStore retains acceptance-ordered entries identifying requests with project observations.
// Empty project keys identify requests with any observations in the bound queue.
// A nonempty project identifies requests with observations for that project.
type ProjectLogByAcceptanceStore interface {
	// Create returns ErrAlreadyExists for an existing complete key without replacing it.
	// Request identity and acceptance time must remain fixed on replay.
	// Each call writes only the supplied entry, not the corresponding entry with a different project key.
	Create(context.Context, entity.ProjectLogByAcceptance) error

	// List returns entries for requests with any project observations, using only empty project keys.
	// Results follow descending acceptance time and bytewise request ID within bounds; empty means no matches.
	List(ctx context.Context, bounds RequestAcceptanceRange) ([]entity.ProjectLogByAcceptance, error)

	// ListByProject requires a nonempty project.
	// Results follow descending acceptance time and bytewise request ID within bounds; empty means no matches.
	ListByProject(ctx context.Context, project string, bounds RequestAcceptanceRange) ([]entity.ProjectLogByAcceptance, error)
}
