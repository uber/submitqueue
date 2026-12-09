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

package dependencyobservation

import (
	"slices"

	shared "github.com/uber/submitqueue/submitqueue/core/dependencyobservation"
	"github.com/uber/submitqueue/submitqueue/entity"
)

func mergeObservation(current entity.BatchDependencyProjection, incoming entity.BatchDependencies, now int64) (entity.BatchDependencyProjection, bool) {
	if current.CoordinatesConflicted {
		return current, false
	}
	prior := current.Observation
	if !sameCoordinates(prior, incoming) {
		next := withoutEvidence(current)
		next.CoordinatesConflicted = true
		return next, true
	}
	lower, higher := incoming.HeadVersion < prior.HeadVersion, incoming.HeadVersion > prior.HeadVersion
	lower, higher = lower || incoming.PathSetVersion < prior.PathSetVersion, higher || incoming.PathSetVersion > prior.PathSetVersion
	for i, coordinate := range incoming.DependencyVersions {
		lower, higher = lower || coordinate.Version < prior.DependencyVersions[i].Version, higher || coordinate.Version > prior.DependencyVersions[i].Version
	}
	if lower && !higher {
		return current, false
	}
	if higher && !lower {
		return entity.BatchDependencyProjection{Observation: shared.Clone(incoming), Coherent: true, Version: current.Version}, true
	}
	if lower && higher {
		next := withoutEvidence(current)
		next.Conflicted = false
		next.Observation.HeadVersion = max(prior.HeadVersion, incoming.HeadVersion)
		next.Observation.PathSetVersion = max(prior.PathSetVersion, incoming.PathSetVersion)
		next.Observation.DependencyVersions = slices.Clone(prior.DependencyVersions)
		for i := range next.Observation.DependencyVersions {
			next.Observation.DependencyVersions[i].Version = max(prior.DependencyVersions[i].Version, incoming.DependencyVersions[i].Version)
		}
		return next, true
	}
	if current.Conflicted {
		return current, false
	}
	if !current.Coherent {
		return entity.BatchDependencyProjection{Observation: shared.Clone(incoming), Coherent: true, Version: current.Version}, true
	}
	if shared.Fingerprint(prior) != shared.Fingerprint(incoming) {
		next := withoutEvidence(current)
		next.Conflicted = true
		return next, true
	}
	// Bad clocks do not erase causal facts or prevent a later valid equal sample.
	if incoming.ObservedAtMs > 0 && incoming.ObservedAtMs <= now && (prior.ObservedAtMs > now || prior.ObservedAtMs < incoming.ObservedAtMs) {
		next := current
		next.Observation = shared.Clone(incoming)
		return next, true
	}
	return current, false
}

func sameCoordinates(left, right entity.BatchDependencies) bool {
	if left.Queue != right.Queue || left.BatchID != right.BatchID || len(left.DependencyVersions) != len(right.DependencyVersions) {
		return false
	}
	for i, coordinate := range left.DependencyVersions {
		if coordinate.BatchID != right.DependencyVersions[i].BatchID {
			return false
		}
	}
	return true
}

func withoutEvidence(current entity.BatchDependencyProjection) entity.BatchDependencyProjection {
	current.Observation = shared.Clone(current.Observation)
	current.Coherent = false
	current.Observation.State = entity.DependencyObservationUnavailable
	current.Observation.PathID = ""
	current.Observation.Dependencies = nil
	current.Observation.ObservedAtMs = 0
	return current
}
