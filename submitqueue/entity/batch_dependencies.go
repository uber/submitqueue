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

package entity

// BatchDependencyVersion names one immutable coordinate of a dependency observation.
type BatchDependencyVersion struct {
	// BatchID is a dependency batch identifier within the observation's queue.
	BatchID string
	// Version is the positive version of that batch snapshot.
	Version int32
}

// BatchDependencies is bounded, non-atomic evidence about one batch.
// Its version vector covers all dependency batches, including resolved ones.
type BatchDependencies struct {
	// Queue scopes every identifier.
	Queue string
	// BatchID is the head batch identifier.
	BatchID string
	// HeadState is the observed head lifecycle state.
	HeadState BatchState
	// HeadVersion is the positive version of the head snapshot.
	HeadVersion int32
	// PathSetVersion is the positive version of the head's path set.
	PathSetVersion int32
	// DependencyVersions names the head's final ordered dependency coordinates.
	DependencyVersions []BatchDependencyVersion
	// State classifies this observation, not the request's lifecycle status.
	State DependencyObservationState
	// ObservedAtMs is the collection start time in Unix epoch milliseconds.
	ObservedAtMs int64
	// PathID is the passed path when State is waiting.
	PathID string
	// Dependencies is the complete bounded unresolved group when State is waiting.
	Dependencies []RequestDependency
}

// BatchDependencyProjection is a gateway-owned causal watermark and optional evidence.
type BatchDependencyProjection struct {
	// Observation holds the watermark's identity, versions and, when coherent, payload.
	Observation BatchDependencies
	// Coherent means one complete observation supplied the watermark and its payload.
	Coherent bool
	// Conflicted means different semantic payloads claimed this exact watermark.
	Conflicted bool
	// CoordinatesConflicted means the immutable dependency coordinate names changed.
	CoordinatesConflicted bool
	// Version is the positive optimistic storage version.
	Version int32
}
