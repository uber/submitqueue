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
	shared "github.com/uber/submitqueue/submitqueue/core/dependencyobservation"
	"github.com/uber/submitqueue/submitqueue/entity"
)

func observationFixture() entity.BatchDependencies {
	return entity.BatchDependencies{Queue: "queue-a", BatchID: "100", HeadState: entity.BatchStateSpeculating, HeadVersion: 4, PathSetVersion: 7, DependencyVersions: []entity.BatchDependencyVersion{{BatchID: "99", Version: 2}}, State: entity.DependencyObservationWaiting, ObservedAtMs: 100, PathID: "passed-path", Dependencies: []entity.RequestDependency{{RequestID: "9000", BatchID: "99", BatchState: entity.BatchStateLanding}}}
}

func TestProjectionCausalOrdering(t *testing.T) {
	base := observationFixture()
	clear := shared.Clone(base)
	clear.DependencyVersions[0].Version = 3
	clear.State = entity.DependencyObservationNotReported
	clear.PathID = ""
	clear.Dependencies = nil
	clear.ObservedAtMs = 1
	paths := shared.Clone(base)
	paths.PathSetVersion = 8
	paths.ObservedAtMs = 999999
	joined := shared.Clone(clear)
	joined.PathSetVersion = 8
	for _, reverse := range []bool{false, true} {
		t.Run(map[bool]string{false: "clear then slow worker", true: "new paths then clear"}[reverse], func(t *testing.T) {
			first, second := clear, paths
			if reverse {
				first, second = second, first
			}
			current := entity.BatchDependencyProjection{Observation: first, Coherent: true, Version: 1}
			merged, changed := mergeObservation(current, second, 1000)
			require.True(t, changed)
			assert.False(t, merged.Coherent)
			assert.Empty(t, merged.Observation.Dependencies)
			assert.Equal(t, int32(8), merged.Observation.PathSetVersion)
			assert.Equal(t, int32(3), merged.Observation.DependencyVersions[0].Version)
			stale := shared.Clone(base)
			stale.ObservedAtMs = 1000
			same, changed := mergeObservation(merged, stale, 1000)
			assert.False(t, changed)
			assert.Equal(t, merged, same)
			repaired, changed := mergeObservation(merged, joined, 1000)
			assert.True(t, changed)
			assert.True(t, repaired.Coherent)
			assert.Equal(t, entity.DependencyObservationNotReported, repaired.Observation.State)
			assert.Equal(t, int32(7), base.PathSetVersion)
			assert.Equal(t, int32(2), base.DependencyVersions[0].Version)
		})
	}
}

func TestProjectionEqualVectorConflicts(t *testing.T) {
	for _, field := range []string{"state", "path", "9000", "batch state", "head state"} {
		t.Run(field, func(t *testing.T) {
			base := observationFixture()
			other := shared.Clone(base)
			switch field {
			case "state":
				other.State = entity.DependencyObservationUnavailable
				other.PathID = ""
				other.Dependencies = nil
			case "path":
				other.PathID = "other-path"
			case "9000":
				other.Dependencies[0].RequestID = "9001"
			case "batch state":
				other.Dependencies[0].BatchState = entity.BatchStateCancelling
			case "head state":
				other.HeadState = entity.BatchStateCancelling
				other.State = entity.DependencyObservationNotReported
				other.PathID = ""
				other.Dependencies = nil
			}
			current := entity.BatchDependencyProjection{Observation: base, Coherent: true, Version: 1}
			conflict, changed := mergeObservation(current, other, 1000)
			require.True(t, changed)
			assert.True(t, conflict.Conflicted)
			assert.False(t, conflict.Coherent)
			assert.Empty(t, conflict.Observation.Dependencies)
			for _, replay := range []entity.BatchDependencies{base, other} {
				same, changed := mergeObservation(conflict, replay, 1000)
				assert.False(t, changed)
				assert.Equal(t, conflict, same)
			}
			newer := shared.Clone(base)
			newer.PathSetVersion++
			repaired, changed := mergeObservation(conflict, newer, 1000)
			assert.True(t, changed)
			assert.True(t, repaired.Coherent)
			assert.False(t, repaired.Conflicted)
		})
	}
}

func TestProjectionClockDoesNotOrderCausality(t *testing.T) {
	base := observationFixture()
	current := entity.BatchDependencyProjection{Observation: base, Coherent: true, Version: 1}
	for _, clock := range []int64{-1, 0, 999999} {
		t.Run(map[int64]string{-1: "negative", 0: "missing", 999999: "future"}[clock], func(t *testing.T) {
			newer := shared.Clone(base)
			newer.DependencyVersions[0].Version++
			newer.State = entity.DependencyObservationNotReported
			newer.PathID = ""
			newer.Dependencies = nil
			newer.ObservedAtMs = clock
			clear, changed := mergeObservation(current, newer, 1000)
			require.True(t, changed)
			assert.Equal(t, newer, clear.Observation)
			stale := shared.Clone(base)
			stale.ObservedAtMs = 1000
			same, changed := mergeObservation(clear, stale, 1000)
			assert.False(t, changed)
			assert.Equal(t, clear, same)
			valid := shared.Clone(newer)
			valid.ObservedAtMs = 1000
			repaired, changed := mergeObservation(clear, valid, 1000)
			assert.True(t, changed)
			assert.False(t, repaired.Conflicted)
			assert.Equal(t, int64(1000), repaired.Observation.ObservedAtMs)
		})
	}
	duplicate := shared.Clone(base)
	duplicate.ObservedAtMs = 99
	unchanged, changed := mergeObservation(current, duplicate, 1000)
	assert.False(t, changed)
	assert.Equal(t, current, unchanged)
	fresh := shared.Clone(base)
	fresh.ObservedAtMs = 200
	updated, changed := mergeObservation(current, fresh, 1000)
	assert.True(t, changed)
	assert.Equal(t, int64(200), updated.Observation.ObservedAtMs)
}

func TestProjectionCoordinateNamesAreImmutable(t *testing.T) {
	current := entity.BatchDependencyProjection{Observation: observationFixture(), Coherent: true, Version: 1}
	altered := shared.Clone(current.Observation)
	altered.DependencyVersions[0].BatchID = "98"
	altered.Dependencies[0].BatchID = "98"
	altered.HeadVersion = 99
	quarantined, changed := mergeObservation(current, altered, 1000)
	require.True(t, changed)
	assert.True(t, quarantined.CoordinatesConflicted)
	assert.Empty(t, quarantined.Observation.Dependencies)
	advanced := shared.Clone(current.Observation)
	advanced.HeadVersion = 100
	unchanged, changed := mergeObservation(quarantined, advanced, 1000)
	assert.False(t, changed)
	assert.Equal(t, quarantined, unchanged)
}

func TestProjectionSemanticConflictThenIncomparableJoin(t *testing.T) {
	base := observationFixture()
	conflict := shared.Clone(base)
	conflict.PathID = "contradictory"
	current, _ := mergeObservation(entity.BatchDependencyProjection{Observation: base, Coherent: true, Version: 1}, conflict, 1000)
	left := shared.Clone(base)
	left.PathSetVersion++
	left.DependencyVersions[0].Version--
	joined, changed := mergeObservation(current, left, 1000)
	require.True(t, changed)
	assert.False(t, joined.Coherent)
	coherent := shared.Clone(base)
	coherent.PathSetVersion++
	repaired, changed := mergeObservation(joined, coherent, 1000)
	require.True(t, changed)
	assert.True(t, repaired.Coherent)
	assert.False(t, repaired.Conflicted)
}
