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

import "github.com/uber/submitqueue/submitqueue/entity"

// ObservedDependencyWait reuses the planner's verdict without taking any action.
// Live path entries are unverifiable without reading their builds, so they make
// the observation unavailable. Inputs are never mutated.
func ObservedDependencyWait(head entity.Batch, set entity.SpeculationPathSet, dependencies []entity.Batch) (entity.DependencyObservationState, entity.SpeculationPath) {
	unavailable := entity.DependencyObservationUnavailable
	if head.State != entity.BatchStateSpeculating || set.Queue != head.Queue || set.Head != head.ID || len(dependencies) != len(head.Dependencies) {
		return unavailable, entity.SpeculationPath{}
	}
	snap := snapshot{batches: make(map[string]entity.Batch, len(dependencies))}
	for i, dep := range dependencies {
		if dep.ID != head.Dependencies[i] || dep.Queue != head.Queue || dep.ID == head.ID {
			return unavailable, entity.SpeculationPath{}
		}
		if _, duplicate := snap.batches[dep.ID]; duplicate {
			return unavailable, entity.SpeculationPath{}
		}
		switch dep.State {
		case entity.BatchStateCreated, entity.BatchStateSpeculating, entity.BatchStateLanding, entity.BatchStateCancelling,
			entity.BatchStateSucceeded, entity.BatchStateFailed, entity.BatchStateCancelled:
		default:
			return unavailable, entity.SpeculationPath{}
		}
		snap.batches[dep.ID] = dep
	}
	seenPaths := make(map[string]struct{}, len(set.Paths))
	for _, entry := range set.Paths {
		if !entry.Status.IsTerminal() || !isWellFormed(entry.Path, head) || entry.ID != entry.Path.ID() || entry.Attempt < 1 {
			return unavailable, entity.SpeculationPath{}
		}
		if _, duplicate := seenPaths[entry.ID]; duplicate {
			return unavailable, entity.SpeculationPath{}
		}
		seenPaths[entry.ID] = struct{}{}
	}
	if decide(head, set, snap) != outcomeWait {
		return entity.DependencyObservationNotReported, entity.SpeculationPath{}
	}
	if entry, ok := livePassedPath(set, snap); ok {
		return entity.DependencyObservationWaiting, entry.Path
	}
	return entity.DependencyObservationNotReported, entity.SpeculationPath{}
}
