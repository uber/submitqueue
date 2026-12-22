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

func testBrokenProjectStore(t *testing.T, ctx context.Context, backend *mysqlstorage.Storage) {
	t.Helper()

	t.Run("conditional opening replacement and deletion", func(t *testing.T) {
		stores, err := backend.For("broken-projects/guards")
		require.NoError(t, err)
		index := stores.GetBrokenProjectStore()
		first := entity.BrokenProject{Project: "service", FirstBrokenRequestID: int64(9)}
		next := entity.BrokenProject{Project: "service", FirstBrokenRequestID: int64(10)}

		_, err = index.Get(ctx, first.Project)
		require.ErrorIs(t, err, storage.ErrNotFound)
		replaced, err := index.Replace(ctx, next, first.FirstBrokenRequestID)
		require.NoError(t, err)
		require.False(t, replaced)
		deleted, err := index.Delete(ctx, first)
		require.NoError(t, err)
		require.False(t, deleted)

		require.NoError(t, index.Create(ctx, first))
		require.ErrorIs(t, index.Create(ctx, next), storage.ErrAlreadyExists)
		got, err := index.Get(ctx, first.Project)
		require.NoError(t, err)
		require.Equal(t, first, got)
		replaced, err = index.Replace(ctx, first, first.FirstBrokenRequestID)
		require.NoError(t, err)
		require.False(t, replaced)

		replaced, err = index.Replace(ctx, next, first.FirstBrokenRequestID)
		require.NoError(t, err)
		require.True(t, replaced)
		replaced, err = index.Replace(ctx, first, first.FirstBrokenRequestID)
		require.NoError(t, err)
		require.False(t, replaced)
		deleted, err = index.Delete(ctx, first)
		require.NoError(t, err)
		require.False(t, deleted)
		got, err = index.Get(ctx, first.Project)
		require.NoError(t, err)
		require.Equal(t, next, got)

		deleted, err = index.Delete(ctx, next)
		require.NoError(t, err)
		require.True(t, deleted)
		_, err = index.Get(ctx, first.Project)
		require.ErrorIs(t, err, storage.ErrNotFound)
		deleted, err = index.Delete(ctx, next)
		require.NoError(t, err)
		require.False(t, deleted)
	})

	t.Run("bytewise pagination after deleted cursor and queue isolation", func(t *testing.T) {
		stores, err := backend.For("broken-projects/main")
		require.NoError(t, err)
		index := stores.GetBrokenProjectStore()
		longProject := strings.Repeat("𐐷", 255)
		for _, project := range []string{"z", "service ", "service", "Service", longProject} {
			require.NoError(t, index.Create(ctx, entity.BrokenProject{Project: project, FirstBrokenRequestID: int64(9)}))
		}

		bounds := storage.BrokenProjectRange{Limit: 2}
		rows, err := index.List(ctx, bounds)
		require.NoError(t, err)
		require.Equal(t, []entity.BrokenProject{{Project: "Service", FirstBrokenRequestID: int64(9)}, {Project: "service", FirstBrokenRequestID: int64(9)}}, rows)
		bounds.AfterProject = rows[1].Project
		deleted, err := index.Delete(ctx, rows[1])
		require.NoError(t, err)
		require.True(t, deleted)
		rows, err = index.List(ctx, bounds)
		require.NoError(t, err)
		require.Equal(t, []entity.BrokenProject{{Project: "service ", FirstBrokenRequestID: int64(9)}, {Project: "z", FirstBrokenRequestID: int64(9)}}, rows)
		bounds.AfterProject = rows[1].Project
		rows, err = index.List(ctx, bounds)
		require.NoError(t, err)
		require.Equal(t, []entity.BrokenProject{{Project: longProject, FirstBrokenRequestID: int64(9)}}, rows)
		bounds.AfterProject = rows[0].Project
		rows, err = index.List(ctx, bounds)
		require.NoError(t, err)
		require.Empty(t, rows)

		other, err := backend.For("broken-projects/Main")
		require.NoError(t, err)
		otherIndex := other.GetBrokenProjectStore()
		rows, err = otherIndex.List(ctx, storage.BrokenProjectRange{Limit: 2})
		require.NoError(t, err)
		require.Empty(t, rows)
		_, err = otherIndex.Get(ctx, "z")
		require.ErrorIs(t, err, storage.ErrNotFound)
		entry := entity.BrokenProject{Project: "z", FirstBrokenRequestID: int64(10)}
		require.NoError(t, otherIndex.Create(ctx, entry))
		entry.FirstBrokenRequestID = int64(11)
		replaced, err := otherIndex.Replace(ctx, entry, 10)
		require.NoError(t, err)
		require.True(t, replaced)
		deleted, err = otherIndex.Delete(ctx, entry)
		require.NoError(t, err)
		require.True(t, deleted)
		got, err := index.Get(ctx, entry.Project)
		require.NoError(t, err)
		require.Equal(t, entity.BrokenProject{Project: "z", FirstBrokenRequestID: int64(9)}, got)
	})

	t.Run("concurrent replacement preserves the winning opening", func(t *testing.T) {
		stores, err := backend.For("broken-projects/race")
		require.NoError(t, err)
		index := stores.GetBrokenProjectStore()
		entry := entity.BrokenProject{Project: "service", FirstBrokenRequestID: int64(9)}
		require.NoError(t, index.Create(ctx, entry))

		type result struct {
			entry    entity.BrokenProject
			replaced bool
			err      error
		}
		results := make(chan result, 2)
		for _, opening := range []int64{10, 11} {
			go func(opening int64) {
				next := entity.BrokenProject{Project: entry.Project, FirstBrokenRequestID: opening}
				replaced, err := index.Replace(ctx, next, entry.FirstBrokenRequestID)
				results <- result{entry: next, replaced: replaced, err: err}
			}(opening)
		}
		var winner entity.BrokenProject
		winners := 0
		for range 2 {
			got := <-results
			require.NoError(t, got.err)
			if got.replaced {
				winner = got.entry
				winners++
			}
		}
		require.Equal(t, 1, winners)
		deleted, err := index.Delete(ctx, entry)
		require.NoError(t, err)
		require.False(t, deleted)
		got, err := index.Get(ctx, entry.Project)
		require.NoError(t, err)
		require.Equal(t, winner, got)
	})
}
