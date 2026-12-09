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

// Package dependencyobservation defines the bounded evidence shared by the
// orchestration producer and the gateway-owned projection.
package dependencyobservation

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"slices"

	"github.com/uber/submitqueue/platform/base/id"
	"github.com/uber/submitqueue/submitqueue/entity"
)

const (
	// MaxBatches bounds the fixed dependency coordinates in an observation.
	MaxBatches = 16
	// MaxPaths bounds source path inspection.
	MaxPaths = 64
	// MaxLinks bounds the complete unresolved group.
	MaxLinks = 20
	// MaxPayloadBytes bounds the private log envelope.
	MaxPayloadBytes = 32 * 1024
	// AdmissionVersionMetadata binds a public member to the committed batch cohort.
	AdmissionVersionMetadata = "batch_version"
)

// Validate checks causal identity and payload shape, independently of source-clock freshness.
func Validate(observation entity.BatchDependencies) error {
	if observation.Queue == "" || len(observation.Queue) > 235 || id.Validate(observation.BatchID) != nil ||
		observation.HeadVersion < 1 || observation.PathSetVersion < 1 || len(observation.DependencyVersions) > MaxBatches {
		return fmt.Errorf("invalid dependency observation identity or versions")
	}
	switch observation.HeadState {
	case entity.BatchStateCreating, entity.BatchStateCreated, entity.BatchStateSpeculating, entity.BatchStateLanding,
		entity.BatchStateCancelling, entity.BatchStateSucceeded, entity.BatchStateFailed, entity.BatchStateCancelled:
	default:
		return fmt.Errorf("unknown dependency observation head state")
	}
	coordinates := make(map[string]struct{}, len(observation.DependencyVersions))
	for _, dependency := range observation.DependencyVersions {
		if dependency.BatchID == observation.BatchID || id.Validate(dependency.BatchID) != nil || dependency.Version < 1 {
			return fmt.Errorf("invalid dependency coordinate")
		}
		if _, duplicate := coordinates[dependency.BatchID]; duplicate {
			return fmt.Errorf("duplicate dependency coordinate")
		}
		coordinates[dependency.BatchID] = struct{}{}
	}
	switch observation.State {
	case entity.DependencyObservationNotReported, entity.DependencyObservationUnavailable:
		if observation.PathID != "" || len(observation.Dependencies) != 0 {
			return fmt.Errorf("non-waiting evidence contains references")
		}
	case entity.DependencyObservationWaiting:
		if observation.HeadState != entity.BatchStateSpeculating || observation.PathID == "" || len(observation.PathID) > 255 ||
			len(observation.Dependencies) == 0 || len(observation.Dependencies) > MaxLinks {
			return fmt.Errorf("invalid waiting evidence")
		}
	default:
		return fmt.Errorf("unknown dependency observation state")
	}
	requests := make(map[string]struct{}, len(observation.Dependencies))
	batchStates := make(map[string]entity.BatchState)
	for _, member := range observation.Dependencies {
		if id.Validate(member.RequestID) != nil {
			return fmt.Errorf("invalid dependency request identifier")
		}
		if _, known := coordinates[member.BatchID]; !known {
			return fmt.Errorf("member has no dependency coordinate")
		}
		if _, duplicate := requests[member.RequestID]; duplicate {
			return fmt.Errorf("duplicate dependency request")
		}
		requests[member.RequestID] = struct{}{}
		switch member.BatchState {
		case entity.BatchStateCreated, entity.BatchStateSpeculating, entity.BatchStateLanding, entity.BatchStateCancelling:
		default:
			return fmt.Errorf("resolved or unknown dependency member")
		}
		if prior, known := batchStates[member.BatchID]; known && prior != member.BatchState {
			return fmt.Errorf("inconsistent dependency member states")
		}
		batchStates[member.BatchID] = member.BatchState
	}
	return nil
}

// Clone copies the observation's caller-owned slices.
func Clone(observation entity.BatchDependencies) entity.BatchDependencies {
	observation.DependencyVersions = slices.Clone(observation.DependencyVersions)
	observation.Dependencies = slices.Clone(observation.Dependencies)
	return observation
}

// Fingerprint names immutable source facts, not collection or delivery time.
func Fingerprint(observation entity.BatchDependencies) string {
	observation.ObservedAtMs = 0
	if len(observation.DependencyVersions) == 0 {
		observation.DependencyVersions = nil
	}
	if len(observation.Dependencies) == 0 {
		observation.Dependencies = nil
	}
	data, _ := json.Marshal(observation) // A value of strings, integers and slices cannot fail.
	digest := sha256.Sum256(data)
	return hex.EncodeToString(digest[:])
}
