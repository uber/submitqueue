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

package messagequeue

import "github.com/uber/submitqueue/submitqueue/entity"

// DependencyObservationEvent is a safe legacy envelope, not a public history event.
const DependencyObservationEvent = "dependency_observation"

// BatchDependenciesToProto copies private evidence without putting it in log metadata.
func BatchDependenciesToProto(observation entity.BatchDependencies) *BatchDependencyObservation {
	wire := &BatchDependencyObservation{
		Queue: observation.Queue, BatchId: observation.BatchID, HeadState: string(observation.HeadState),
		HeadVersion: observation.HeadVersion, PathSetVersion: observation.PathSetVersion,
		State: string(observation.State), ObservedAtMs: observation.ObservedAtMs, PathId: observation.PathID,
	}
	for _, dependency := range observation.DependencyVersions {
		wire.DependencyVersions = append(wire.DependencyVersions, &BatchDependencyVersion{
			BatchId: dependency.BatchID, Version: dependency.Version,
		})
	}
	for _, dependency := range observation.Dependencies {
		wire.Dependencies = append(wire.Dependencies, &BatchDependencyMember{
			RequestId: dependency.RequestID, BatchId: dependency.BatchID, BatchState: string(dependency.BatchState),
		})
	}
	return wire
}

// BatchDependenciesFromProto copies private evidence into a framework-neutral value.
func BatchDependenciesFromProto(wire *BatchDependencyObservation) entity.BatchDependencies {
	observation := entity.BatchDependencies{
		Queue: wire.GetQueue(), BatchID: wire.GetBatchId(), HeadState: entity.BatchState(wire.GetHeadState()),
		HeadVersion: wire.GetHeadVersion(), PathSetVersion: wire.GetPathSetVersion(),
		State: entity.DependencyObservationState(wire.GetState()), ObservedAtMs: wire.GetObservedAtMs(), PathID: wire.GetPathId(),
	}
	for _, dependency := range wire.GetDependencyVersions() {
		observation.DependencyVersions = append(observation.DependencyVersions, entity.BatchDependencyVersion{
			BatchID: dependency.GetBatchId(), Version: dependency.GetVersion(),
		})
	}
	for _, dependency := range wire.GetDependencies() {
		observation.Dependencies = append(observation.Dependencies, entity.RequestDependency{
			RequestID: dependency.GetRequestId(), BatchID: dependency.GetBatchId(), BatchState: entity.BatchState(dependency.GetBatchState()),
		})
	}
	return observation
}
