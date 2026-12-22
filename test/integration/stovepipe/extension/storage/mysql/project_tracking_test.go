// Copyright (c) 2026 Uber Technologies, Inc.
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

package mysql

import (
	"context"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/uber/submitqueue/stovepipe/entity"
	"github.com/uber/submitqueue/stovepipe/extension/storage"
	mysqlstorage "github.com/uber/submitqueue/stovepipe/extension/storage/mysql"
)

func testProjectTrackingStore(t *testing.T, ctx context.Context, backend *mysqlstorage.Storage) {
	t.Helper()

	t.Run("checkpoint persistence and queue isolation", func(t *testing.T) {
		bound, err := backend.For("project-tracking/main")
		require.NoError(t, err)
		checkpoints := bound.GetProjectTrackingStore()
		state := entity.ProjectTrackingState{RequestID: int64(10), Phase: entity.ProjectTrackingPhaseRefreshing, Version: 1}
		_, err = checkpoints.Get(ctx)
		require.ErrorIs(t, err, storage.ErrNotFound)
		require.ErrorIs(t, checkpoints.Update(ctx, state, 1, 2), storage.ErrVersionMismatch)
		require.NoError(t, checkpoints.Create(ctx, state))
		require.ErrorIs(t, checkpoints.Create(ctx, state), storage.ErrAlreadyExists)
		got, err := checkpoints.Get(ctx)
		require.NoError(t, err)
		require.Equal(t, state, got)

		state.CursorProject = strings.Repeat("𐐷", 255)
		for _, phase := range []entity.ProjectTrackingPhase{
			entity.ProjectTrackingPhaseRefreshing, entity.ProjectTrackingPhaseFinalizing,
			entity.ProjectTrackingPhaseFinalized, entity.ProjectTrackingPhaseAbandoning,
			entity.ProjectTrackingPhaseAbandoned,
		} {
			state.Phase = phase
			oldVersion, newVersion := state.Version, state.Version+2
			require.NoError(t, checkpoints.Update(ctx, state, oldVersion, newVersion))
			require.Equal(t, oldVersion, state.Version)
			require.ErrorIs(t, checkpoints.Update(ctx, state, oldVersion, newVersion+1), storage.ErrVersionMismatch)
			state.Version = newVersion
			got, err = checkpoints.Get(ctx)
			require.NoError(t, err)
			require.Equal(t, state, got)
		}

		previous := state
		state.RequestID = int64(11)
		state.CursorProject = ""
		state.Phase = entity.ProjectTrackingPhaseRefreshing
		newVersion := state.Version + 1
		require.NoError(t, checkpoints.Update(ctx, state, state.Version, newVersion))
		state.Version = newVersion
		require.ErrorIs(t, checkpoints.Update(ctx, previous, previous.Version, newVersion+1), storage.ErrVersionMismatch)
		got, err = checkpoints.Get(ctx)
		require.NoError(t, err)
		require.Equal(t, state, got)

		other, err := backend.For("project-tracking/Main")
		require.NoError(t, err)
		_, err = other.GetProjectTrackingStore().Get(ctx)
		require.ErrorIs(t, err, storage.ErrNotFound)
		isolated := entity.ProjectTrackingState{RequestID: int64(11), Phase: entity.ProjectTrackingPhaseRefreshing, Version: 1}
		require.NoError(t, other.GetProjectTrackingStore().Create(ctx, isolated))
		isolated.Phase = entity.ProjectTrackingPhaseFinalized
		require.NoError(t, other.GetProjectTrackingStore().Update(ctx, isolated, 1, 2))
		got, err = checkpoints.Get(ctx)
		require.NoError(t, err)
		require.Equal(t, state, got)
	})

	t.Run("only one competing cursor update succeeds", func(t *testing.T) {
		bound, err := backend.For("project-tracking/race")
		require.NoError(t, err)
		checkpoints := bound.GetProjectTrackingStore()
		initial := entity.ProjectTrackingState{RequestID: int64(10), Phase: entity.ProjectTrackingPhaseRefreshing, Version: 1}
		require.NoError(t, checkpoints.Create(ctx, initial))
		type result struct {
			state entity.ProjectTrackingState
			err   error
		}
		results := make(chan result, 2)
		for _, project := range []string{"service-a", "service-b"} {
			go func(project string) {
				candidate := initial
				candidate.CursorProject = project
				err := checkpoints.Update(ctx, candidate, 1, 2)
				if err == nil {
					candidate.Version = 2
				}
				results <- result{state: candidate, err: err}
			}(project)
		}
		var winner entity.ProjectTrackingState
		winners := 0
		for range 2 {
			got := <-results
			if got.err == nil {
				winner = got.state
				winners++
			} else {
				require.ErrorIs(t, got.err, storage.ErrVersionMismatch)
			}
		}
		require.Equal(t, 1, winners)
		got, err := checkpoints.Get(ctx)
		require.NoError(t, err)
		require.Equal(t, winner, got)
	})
}
