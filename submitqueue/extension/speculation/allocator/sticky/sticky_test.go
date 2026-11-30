// Copyright (c) 2025 Uber Technologies, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package sticky

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/uber/submitqueue/submitqueue/entity"
	generatormock "github.com/uber/submitqueue/submitqueue/extension/speculation/generator/mock"
)

// candidate builds a one-dependency candidate path for the given head and
// assumption.
func candidate(head string, assumption entity.DependencyAssumption, dep string) entity.CandidatePath {
	return entity.CandidatePath{
		Path: entity.SpeculationPath{
			Head:         head,
			Dependencies: []entity.PathDependency{{Batch: dep, Assumption: assumption}},
		},
	}
}

// fundedSet returns a path set holding one entry for head at the given status,
// whose ID matches candidate(head, assumption, dep) so it lines up with an
// iterator item.
func fundedSet(head string, assumption entity.DependencyAssumption, dep string, status entity.SpeculationPathStatus) entity.SpeculationPathSet {
	c := candidate(head, assumption, dep)
	return entity.SpeculationPathSet{
		Head:  head,
		Paths: []entity.SpeculationPathEntry{{ID: c.Path.ID(), Path: c.Path, Status: status}},
	}
}

func TestSticky_Allocate(t *testing.T) {
	tests := []struct {
		name     string
		budget   int
		pathSets []entity.SpeculationPathSet
		items    []entity.CandidatePath
		iterFail bool
		wantErr  bool
		// wantIdx are indices into items expected to be proposed as builds, in order.
		wantIdx []int
	}{
		{
			name:   "fills free budget in order",
			budget: 2,
			items: []entity.CandidatePath{
				candidate("2", entity.DependencyAssumptionSucceeds, "1"),
				candidate("2", entity.DependencyAssumptionFails, "1"),
				candidate("3", entity.DependencyAssumptionSucceeds, "1"),
			},
			wantIdx: []int{0, 1},
		},
		{
			name:     "keeps in-flight path funded and fills the free slot",
			budget:   2,
			pathSets: []entity.SpeculationPathSet{fundedSet("2", entity.DependencyAssumptionSucceeds, "1", entity.SpeculationPathStatusBuilding)},
			items: []entity.CandidatePath{
				candidate("2", entity.DependencyAssumptionSucceeds, "1"), // already funded -> skipped
				candidate("2", entity.DependencyAssumptionFails, "1"),    // fills the one free slot
			},
			wantIdx: []int{1},
		},
		{
			name:     "terminal entry does not charge budget",
			budget:   1,
			pathSets: []entity.SpeculationPathSet{fundedSet("2", entity.DependencyAssumptionSucceeds, "1", entity.SpeculationPathStatusPassed)},
			items:    []entity.CandidatePath{candidate("3", entity.DependencyAssumptionFails, "1")},
			wantIdx:  []int{0},
		},
		{
			// The generator enumerates the whole space, so a path whose build
			// already ran comes back round as a candidate — even as the
			// top-ranked one. It must be skipped without spending the slot, which
			// then goes to the next eligible candidate.
			name:     "skips a passed top candidate without spending the slot",
			budget:   1,
			pathSets: []entity.SpeculationPathSet{fundedSet("2", entity.DependencyAssumptionSucceeds, "1", entity.SpeculationPathStatusPassed)},
			items: []entity.CandidatePath{
				candidate("2", entity.DependencyAssumptionSucceeds, "1"), // the passed path itself
				candidate("2", entity.DependencyAssumptionFails, "1"),
			},
			wantIdx: []int{1},
		},
		{
			name:     "skips a failed top candidate without spending the slot",
			budget:   1,
			pathSets: []entity.SpeculationPathSet{fundedSet("2", entity.DependencyAssumptionSucceeds, "1", entity.SpeculationPathStatusFailed)},
			items: []entity.CandidatePath{
				candidate("2", entity.DependencyAssumptionSucceeds, "1"), // the failed path itself
				candidate("2", entity.DependencyAssumptionFails, "1"),
			},
			wantIdx: []int{1},
		},
		{
			name:     "skips a cancelled top candidate without spending the slot",
			budget:   1,
			pathSets: []entity.SpeculationPathSet{fundedSet("2", entity.DependencyAssumptionSucceeds, "1", entity.SpeculationPathStatusCancelled)},
			items: []entity.CandidatePath{
				candidate("2", entity.DependencyAssumptionSucceeds, "1"), // the cancelled path itself
				candidate("2", entity.DependencyAssumptionFails, "1"),
			},
			wantIdx: []int{1},
		},
		{
			name:     "pending entry charges budget",
			budget:   1,
			pathSets: []entity.SpeculationPathSet{fundedSet("2", entity.DependencyAssumptionSucceeds, "1", entity.SpeculationPathStatusPending)},
			items:    []entity.CandidatePath{candidate("3", entity.DependencyAssumptionSucceeds, "1")},
			wantIdx:  nil,
		},
		{
			// Cancelling is non-terminal, so it still charges the budget: sticky
			// must not spend a slot it only expects the cancel to free, which would
			// oversubscribe the hard cap on concurrent builds.
			name:     "cancelling entry charges budget",
			budget:   1,
			pathSets: []entity.SpeculationPathSet{fundedSet("2", entity.DependencyAssumptionSucceeds, "1", entity.SpeculationPathStatusCancelling)},
			items:    []entity.CandidatePath{candidate("3", entity.DependencyAssumptionSucceeds, "1")},
			wantIdx:  nil,
		},
		{
			// A zero-valued status is a data defect: any reading of the record
			// could be wrong, so sticky fails fast rather than guessing.
			name:     "entry with no status fails fast",
			budget:   1,
			pathSets: []entity.SpeculationPathSet{fundedSet("2", entity.DependencyAssumptionSucceeds, "1", entity.SpeculationPathStatusUnknown)},
			items:    []entity.CandidatePath{candidate("3", entity.DependencyAssumptionSucceeds, "1")},
			wantErr:  true,
		},
		{
			name:   "deduplicates a repeated candidate",
			budget: 5,
			items: []entity.CandidatePath{
				candidate("2", entity.DependencyAssumptionSucceeds, "1"),
				candidate("2", entity.DependencyAssumptionSucceeds, "1"),
			},
			wantIdx: []int{0},
		},
		{
			name:     "propagates iterator error",
			budget:   2,
			iterFail: true,
			wantErr:  true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			index := 0
			iter := generatormock.NewMockIterator(gomock.NewController(t))
			iter.EXPECT().Next(gomock.Any()).DoAndReturn(func(context.Context) (entity.CandidatePath, bool, error) {
				if tt.iterFail {
					return entity.CandidatePath{}, false, errors.New("iterator boom")
				}
				if index >= len(tt.items) {
					return entity.CandidatePath{}, false, nil
				}
				item := tt.items[index]
				index++
				return item, true, nil
			}).AnyTimes()
			got, err := New(tt.budget).Allocate(context.Background(), tt.pathSets, iter)
			if tt.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)

			require.Len(t, got, len(tt.wantIdx))
			for i, idx := range tt.wantIdx {
				assert.Equal(t, entity.PathActionBuild, got[i].Action)
				assert.Equal(t, tt.items[idx].Path.ID(), got[i].Path.ID())
			}
		})
	}
}

func TestSticky_HonorsCancelledContext(t *testing.T) {
	// The run's output is all-or-nothing: a partial action list would fund an
	// arbitrary prefix of the ranking, so cancellation yields no actions at all.
	items := []entity.CandidatePath{
		candidate("2", entity.DependencyAssumptionSucceeds, "1"),
		candidate("2", entity.DependencyAssumptionFails, "1"),
	}

	t.Run("cancelled before the first pull", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		iter := generatormock.NewMockIterator(gomock.NewController(t))

		got, err := New(5).Allocate(ctx, nil, iter)
		require.ErrorIs(t, err, context.Canceled)
		assert.Nil(t, got)
	})

	t.Run("expired deadline", func(t *testing.T) {
		ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Minute))
		defer cancel()

		iter := generatormock.NewMockIterator(gomock.NewController(t))

		got, err := New(5).Allocate(ctx, nil, iter)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		assert.Nil(t, got)
	})

	t.Run("iterator that ignores cancellation cannot spin the loop", func(t *testing.T) {
		// endlessIter never reports cancellation and never runs out, so the
		// allocator's own check is the only thing that stops the pull loop.
		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		iter := generatormock.NewMockIterator(gomock.NewController(t))
		iter.EXPECT().Next(gomock.Any()).Return(items[0], true, nil).AnyTimes()

		got, err := New(5).Allocate(ctx, nil, iter)
		require.ErrorIs(t, err, context.Canceled)
		assert.Nil(t, got)
	})
}
