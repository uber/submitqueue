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
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/uber/submitqueue/submitqueue/entity"
)

func validObservation() entity.BatchDependencies {
	return entity.BatchDependencies{
		Queue: "q", BatchID: "100", HeadState: entity.BatchStateSpeculating, HeadVersion: 3, PathSetVersion: 7,
		DependencyVersions: []entity.BatchDependencyVersion{{BatchID: "99", Version: 2}},
		State:              entity.DependencyObservationWaiting, PathID: "passed-path", ObservedAtMs: 1000,
		Dependencies: []entity.RequestDependency{{RequestID: "9000", BatchID: "99", BatchState: entity.BatchStateLanding}},
	}
}

func TestValidateCausalShapeIndependentlyOfClock(t *testing.T) {
	for _, timestamp := range []int64{-1, 0, 1000, 1 << 62} {
		value := validObservation()
		value.ObservedAtMs = timestamp
		require.NoError(t, Validate(value), "clock rejection must not discard a valid causal clear")
	}
	tests := []struct {
		name string
		edit func(*entity.BatchDependencies)
	}{
		{"missing head version", func(v *entity.BatchDependencies) { v.HeadVersion = 0 }},
		{"cross-head coordinate", func(v *entity.BatchDependencies) { v.DependencyVersions[0].BatchID = v.BatchID }},
		{"duplicate coordinate", func(v *entity.BatchDependencies) {
			v.DependencyVersions = append(v.DependencyVersions, v.DependencyVersions[0])
		}},
		{"unknown head lifecycle", func(v *entity.BatchDependencies) { v.HeadState = "" }},
		{"waiting after leaving speculation", func(v *entity.BatchDependencies) { v.HeadState = entity.BatchStateLanding }},
		{"member not in coordinate set", func(v *entity.BatchDependencies) { v.Dependencies[0].BatchID = "98" }},
		{"duplicate request", func(v *entity.BatchDependencies) { v.Dependencies = append(v.Dependencies, v.Dependencies[0]) }},
		{"terminal member", func(v *entity.BatchDependencies) { v.Dependencies[0].BatchState = entity.BatchStateSucceeded }},
		{"clear retaining private references", func(v *entity.BatchDependencies) { v.State = entity.DependencyObservationNotReported }},
		{"over link cap", func(v *entity.BatchDependencies) {
			for index := 0; index <= MaxLinks; index++ {
				v.Dependencies = append(v.Dependencies, entity.RequestDependency{})
			}
		}},
		{"over coordinate cap", func(v *entity.BatchDependencies) {
			for index := 0; index <= MaxBatches; index++ {
				v.DependencyVersions = append(v.DependencyVersions, entity.BatchDependencyVersion{})
			}
		}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			value := validObservation()
			test.edit(&value)
			require.Error(t, Validate(value))
		})
	}
}

func TestFingerprintIgnoresOnlyObservationTimeAndCloneOwnsSlices(t *testing.T) {
	original := validObservation()
	copy := Clone(original)
	copy.ObservedAtMs++
	assert.Equal(t, Fingerprint(original), Fingerprint(copy))
	copy.DependencyVersions[0].Version++
	assert.NotEqual(t, Fingerprint(original), Fingerprint(copy))
	assert.Equal(t, int32(2), original.DependencyVersions[0].Version)
	copy = Clone(original)
	copy.Dependencies[0].RequestID = "9002"
	assert.NotEqual(t, Fingerprint(original), Fingerprint(copy))
	assert.Equal(t, "9000", original.Dependencies[0].RequestID)
}
