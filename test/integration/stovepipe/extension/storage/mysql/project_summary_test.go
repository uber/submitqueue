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

func testProjectSummaryStore(t *testing.T, ctx context.Context, backend *mysqlstorage.Storage) {
	t.Helper()
	bound, err := backend.For("projects/main")
	require.NoError(t, err)
	other, err := backend.For("Projects/main")
	require.NoError(t, err)

	t.Run("initial green result and later green observation", func(t *testing.T) {
		summaries := bound.GetProjectSummaryStore()
		green := entity.ProjectSummary{Project: "initial-green", Degree: entity.DegreeGreen,
			RequestID: int64(1), ChangedAtMs: 1000, Version: 1}
		_, err := summaries.Get(ctx, green.Project)
		require.ErrorIs(t, err, storage.ErrNotFound)
		require.NoError(t, summaries.Create(ctx, green))
		got, err := summaries.Get(ctx, green.Project)
		require.NoError(t, err)
		require.Equal(t, green, got)

		green.RequestID = int64(2)
		require.NoError(t, summaries.Update(ctx, green, 1, 2))
		green.Version = 2
		got, err = summaries.Get(ctx, green.Project)
		require.NoError(t, err)
		require.Equal(t, green, got)
	})

	t.Run("summary persistence and queue isolation", func(t *testing.T) {
		summaries := bound.GetProjectSummaryStore()
		first := entity.ProjectSummary{Project: "service", Degree: entity.DegreeBroken, RequestID: int64(2),
			ChangedAtMs: 1000, FirstBrokenRequestID: int64(1), BrokenSinceMs: 1000, Version: 1}
		_, err := summaries.Get(ctx, first.Project)
		require.ErrorIs(t, err, storage.ErrNotFound)
		require.ErrorIs(t, summaries.Update(ctx, first, 1, 2), storage.ErrVersionMismatch)
		require.NoError(t, summaries.Create(ctx, first))
		require.ErrorIs(t, summaries.Create(ctx, first), storage.ErrAlreadyExists)
		got, err := summaries.Get(ctx, first.Project)
		require.NoError(t, err)
		require.Equal(t, first, got)

		partial := first
		partial.RequestID = int64(3)
		partial.Degree = entity.DegreePartial
		require.NoError(t, summaries.Update(ctx, partial, first.Version, 2))
		partial.Version = 2
		got, err = summaries.Get(ctx, first.Project)
		require.NoError(t, err)
		require.Equal(t, partial, got)

		recovered := entity.ProjectSummary{Project: first.Project, RequestID: int64(4), ChangedAtMs: 3000}
		require.NoError(t, summaries.Update(ctx, recovered, partial.Version, 7))
		require.ErrorIs(t, summaries.Update(ctx, first, first.Version, 8), storage.ErrVersionMismatch)
		require.Zero(t, recovered.Version)
		recovered.Version = 7
		got, err = summaries.Get(ctx, first.Project)
		require.NoError(t, err)
		require.Equal(t, recovered, got)

		_, err = other.GetProjectSummaryStore().Get(ctx, first.Project)
		require.ErrorIs(t, err, storage.ErrNotFound)
		require.NoError(t, other.GetProjectSummaryStore().Create(ctx, first))
		require.NoError(t, other.GetProjectSummaryStore().Update(ctx, first, 1, 2))
		got, err = summaries.Get(ctx, first.Project)
		require.NoError(t, err)
		require.Equal(t, recovered, got)

		for _, project := range []string{"Service", "service ", strings.Repeat("𐐷", 255)} {
			value := first
			value.Project = project
			require.NoError(t, summaries.Create(ctx, value))
			got, err := summaries.Get(ctx, project)
			require.NoError(t, err)
			require.Equal(t, value, got)
		}
	})

	t.Run("summary conditional-write race", func(t *testing.T) {
		summaries := bound.GetProjectSummaryStore()
		summary := entity.ProjectSummary{Project: "concurrent", Degree: entity.DegreeBroken, RequestID: int64(1),
			ChangedAtMs: 1000, FirstBrokenRequestID: int64(1), BrokenSinceMs: 1000, Version: 1}
		require.NoError(t, summaries.Create(ctx, summary))
		results := make(chan error, 2)
		for _, requestID := range []int64{2, 3} {
			go func(requestID int64) {
				candidate := summary
				candidate.RequestID = requestID
				results <- summaries.Update(ctx, candidate, 1, 2)
			}(requestID)
		}
		winners := 0
		for range 2 {
			err := <-results
			if err == nil {
				winners++
			} else {
				require.ErrorIs(t, err, storage.ErrVersionMismatch)
			}
		}
		require.Equal(t, 1, winners)
		got, err := summaries.Get(ctx, summary.Project)
		require.NoError(t, err)
		require.EqualValues(t, 2, got.Version)
	})
	t.Run("list includes green and broken projects in bytewise order", func(t *testing.T) {
		scoped, err := backend.For("project-list/main")
		require.NoError(t, err)
		summaries := scoped.GetProjectSummaryStore()
		projects := []string{"A", "a", "a ", "𐐷"}
		for i, project := range projects {
			value := entity.ProjectSummary{Project: project, RequestID: int64(2), ChangedAtMs: 1000, Version: 1}
			if i == 1 {
				value.Degree = 1
				value.FirstBrokenRequestID = int64(1)
				value.BrokenSinceMs = 500
			}
			require.NoError(t, summaries.Create(ctx, value))
		}
		first, err := summaries.List(ctx, storage.ProjectSummaryRange{Limit: 2})
		require.NoError(t, err)
		require.Len(t, first, 2)
		require.Equal(t, "A", first[0].Project)
		require.Equal(t, "a", first[1].Project)
		next, err := summaries.List(ctx, storage.ProjectSummaryRange{AfterProject: first[1].Project, Limit: 3})
		require.NoError(t, err)
		require.Len(t, next, 2)
		require.Equal(t, "a ", next[0].Project)
		require.Equal(t, "𐐷", next[1].Project)
		isolated, err := other.GetProjectSummaryStore().List(ctx, storage.ProjectSummaryRange{Limit: 20})
		require.NoError(t, err)
		for _, row := range isolated {
			require.NotEqual(t, "A", row.Project)
		}
	})

}
