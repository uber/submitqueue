// Copyright (c) 2026 Uber Technologies, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package speculate

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/uber/submitqueue/submitqueue/entity"
)

func TestObservedDependencyWait(t *testing.T) {
	tests := []struct {
		name   string
		change func(*entity.Batch, *entity.SpeculationPathSet, []entity.Batch)
		state  entity.DependencyObservationState
	}{
		{name: "passed path awaits an unresolved dependency", state: entity.DependencyObservationWaiting},
		{name: "landing dependency is not settled", change: func(_ *entity.Batch, _ *entity.SpeculationPathSet, deps []entity.Batch) {
			deps[0].State = entity.BatchStateLanding
		}, state: entity.DependencyObservationWaiting},
		{name: "cancellation intent is not a settled failure", change: func(_ *entity.Batch, _ *entity.SpeculationPathSet, deps []entity.Batch) {
			deps[0].State = entity.BatchStateCancelling
		}, state: entity.DependencyObservationWaiting},
		{name: "settled assumptions are landable, not blockers", change: func(_ *entity.Batch, _ *entity.SpeculationPathSet, deps []entity.Batch) {
			deps[0].State = entity.BatchStateSucceeded
		}, state: entity.DependencyObservationNotReported},
		{name: "complete bypass coverage is not a dependency wait", change: func(_ *entity.Batch, set *entity.SpeculationPathSet, _ []entity.Batch) {
			set.Paths = append(set.Paths, passedPath(entity.DependencyAssumptionFails, entity.DependencyAssumptionFails))
		}, state: entity.DependencyObservationNotReported},
		{name: "contradicted passed path is not live evidence", change: func(_ *entity.Batch, _ *entity.SpeculationPathSet, deps []entity.Batch) {
			deps[1].State = entity.BatchStateSucceeded
		}, state: entity.DependencyObservationNotReported},
		{name: "a live replacement path can report waiting", change: func(_ *entity.Batch, set *entity.SpeculationPathSet, deps []entity.Batch) {
			deps[1].State = entity.BatchStateSucceeded
			set.Paths = append(set.Paths, passedPath(entity.DependencyAssumptionSucceeds, entity.DependencyAssumptionSucceeds))
		}, state: entity.DependencyObservationWaiting},
		{name: "no successful path does not imply dependency waiting", change: func(_ *entity.Batch, set *entity.SpeculationPathSet, _ []entity.Batch) {
			set.Paths[0].Status = entity.SpeculationPathStatusFailed
		}, state: entity.DependencyObservationNotReported},
		{name: "a live build might already complete bypass coverage", change: func(_ *entity.Batch, set *entity.SpeculationPathSet, _ []entity.Batch) {
			alternative := passedPath(entity.DependencyAssumptionFails, entity.DependencyAssumptionFails)
			alternative.Status = entity.SpeculationPathStatusBuilding
			set.Paths = append(set.Paths, alternative)
		}, state: entity.DependencyObservationUnavailable},
		{name: "a malformed passed path is not evidence", change: func(_ *entity.Batch, set *entity.SpeculationPathSet, _ []entity.Batch) {
			set.Paths[0].Path.Dependencies = set.Paths[0].Path.Dependencies[:1]
			set.Paths[0].ID = set.Paths[0].Path.ID()
		}, state: entity.DependencyObservationUnavailable},
		{name: "unknown dependency state is unavailable", change: func(_ *entity.Batch, _ *entity.SpeculationPathSet, deps []entity.Batch) {
			deps[0].State = entity.BatchStateUnknown
		}, state: entity.DependencyObservationUnavailable},
		{name: "a cross-queue dependency is unavailable", change: func(_ *entity.Batch, _ *entity.SpeculationPathSet, deps []entity.Batch) {
			deps[0].Queue = "other"
		}, state: entity.DependencyObservationUnavailable},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			batch := entity.Batch{ID: head, Queue: "q", State: entity.BatchStateSpeculating, Dependencies: []string{dep1, dep2}}
			set := setOf(passedPath(entity.DependencyAssumptionSucceeds, entity.DependencyAssumptionFails))
			set.Queue = "q"
			deps := []entity.Batch{
				{ID: dep1, Queue: "q", State: entity.BatchStateSpeculating},
				{ID: dep2, Queue: "q", State: entity.BatchStateFailed},
			}
			if tt.change != nil {
				tt.change(&batch, &set, deps)
			}
			state, path := ObservedDependencyWait(batch, set, deps)
			assert.Equal(t, tt.state, state)
			if state == entity.DependencyObservationWaiting {
				assert.Equal(t, head, path.Head)
				assert.Len(t, path.Dependencies, 2)
			} else {
				assert.Empty(t, path.Head)
			}
		})
	}
}
