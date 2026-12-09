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

// DependencyObservationState classifies evidence about a dependency wait.
type DependencyObservationState string

const (
	// DependencyObservationUnknown is the zero-value sentinel.
	DependencyObservationUnknown DependencyObservationState = ""
	// DependencyObservationUnavailable means the evidence could not be verified.
	DependencyObservationUnavailable DependencyObservationState = "unavailable"
	// DependencyObservationNotReported means no dependency wait was observed.
	DependencyObservationNotReported DependencyObservationState = "not_reported"
	// DependencyObservationWaiting means a passed path still has unresolved assumptions.
	DependencyObservationWaiting DependencyObservationState = "waiting"
)

// RequestDependency is one member of an unresolved dependency batch.
type RequestDependency struct {
	// RequestID is the opaque request identifier within the observation's queue.
	RequestID string
	// BatchID is the dependency batch containing RequestID.
	BatchID string
	// BatchState is the observed batch lifecycle state, not a request status.
	BatchState BatchState
}

// RequestDependencies is bounded observational evidence, not an atomic live view.
type RequestDependencies struct {
	// Queue scopes every identifier in the observation.
	Queue string
	// RequestID is the request described by the observation.
	RequestID string
	// BatchID is the request's observed batch.
	BatchID string
	// State distinguishes verified waiting, no reported wait, and unavailable evidence.
	State DependencyObservationState
	// ObservedAtMs is when observation began, in Unix epoch milliseconds.
	ObservedAtMs int64
	// PathID identifies the passed path when State is waiting.
	PathID string
	// Dependencies contains at most twenty request references, all within Queue.
	Dependencies []RequestDependency
}
