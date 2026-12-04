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

	t.Run("project recovery boundary", func(t *testing.T) {
		value := entity.ProjectSummary{Project: "recovery", RequestID: "10", Degree: 1, ObservedAtMs: 10000, FirstBrokenRequestID: "10", BrokenSinceMs: 10000, LastGreenRequestID: "9", Version: 1}
		require.NoError(t, bound.GetProjectSummaryStore().Create(ctx, value))
		got, err := bound.GetProjectSummaryStore().Get(ctx, value.Project)
		require.NoError(t, err)
		require.Equal(t, value, got)
		value.RequestID = "12"
		value.LastGreenRequestID = "11"
		value.FirstBrokenRequestID = "12"
		require.NoError(t, bound.GetProjectSummaryStore().Update(ctx, value, 1, 2))
		value.Version = 2
		got, err = bound.GetProjectSummaryStore().Get(ctx, value.Project)
		require.NoError(t, err)
		require.Equal(t, value, got)
	})

	t.Run("summary persistence and queue isolation", func(t *testing.T) {
		summaries := bound.GetProjectSummaryStore()
		first := entity.ProjectSummary{Project: "service", Degree: entity.DegreeBroken, RequestID: "2",
			ObservedAtMs: 2000, FirstBrokenRequestID: "1", BrokenSinceMs: 1000, Version: 1}
		_, err := summaries.Get(ctx, first.Project)
		require.ErrorIs(t, err, storage.ErrNotFound)
		require.ErrorIs(t, summaries.Update(ctx, first, 1, 2), storage.ErrVersionMismatch)
		require.NoError(t, summaries.Create(ctx, first))
		require.ErrorIs(t, summaries.Create(ctx, first), storage.ErrAlreadyExists)
		got, err := summaries.Get(ctx, first.Project)
		require.NoError(t, err)
		require.Equal(t, first, got)

		green := entity.ProjectSummary{Project: first.Project, RequestID: "3", ObservedAtMs: 3000}
		require.NoError(t, summaries.Update(ctx, green, first.Version, 7))
		require.ErrorIs(t, summaries.Update(ctx, first, first.Version, 8), storage.ErrVersionMismatch)
		require.Zero(t, green.Version)
		green.Version = 7
		got, err = summaries.Get(ctx, first.Project)
		require.NoError(t, err)
		require.Equal(t, green, got)

		_, err = other.GetProjectSummaryStore().Get(ctx, first.Project)
		require.ErrorIs(t, err, storage.ErrNotFound)
		require.NoError(t, other.GetProjectSummaryStore().Create(ctx, first))
		require.NoError(t, other.GetProjectSummaryStore().Update(ctx, first, 1, 2))
		got, err = summaries.Get(ctx, first.Project)
		require.NoError(t, err)
		require.Equal(t, green, got)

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
		summary := entity.ProjectSummary{Project: "concurrent", RequestID: "1", ObservedAtMs: 1000, Version: 1}
		require.NoError(t, summaries.Create(ctx, summary))
		results := make(chan error, 2)
		for _, requestID := range []string{"2", "3"} {
			go func(requestID string) {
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
}
