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
	"errors"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/uber/submitqueue/stovepipe/entity"
	"github.com/uber/submitqueue/stovepipe/extension/storage"
	mysqlstorage "github.com/uber/submitqueue/stovepipe/extension/storage/mysql"
)

func testProjectLogStore(t *testing.T, ctx context.Context, backend *mysqlstorage.Storage) {
	t.Helper()
	bound, err := backend.For("history/main")
	require.NoError(t, err)
	other, err := backend.For("History/main")
	require.NoError(t, err)
	logs := bound.GetProjectLogStore()
	opening := entity.ProjectLog{Project: "service", RequestID: int64(9), Degree: 0.5,
		TimestampMs: 1000, StateSource: entity.ProjectStateSourceFact, FirstBrokenRequestID: int64(9), BrokenSinceMs: 1000}

	t.Run("request prefix pagination independent of requests", func(t *testing.T) {
		var expected []entity.ProjectLog
		for i, project := range []string{"history/A", "history/a", "history/a ", "history/z", "history/𐐷"} {
			log := entity.ProjectLog{Project: project, RequestID: int64(10), TimestampMs: int64(i + 1), StateSource: entity.ProjectStateSourceFact}
			require.NoError(t, logs.Create(ctx, log))
			expected = append(expected, log)
		}
		otherRequest := expected[0]
		for _, requestID := range []int64{9, 100} {
			otherRequest.RequestID = requestID
			require.NoError(t, logs.Create(ctx, otherRequest))
		}
		otherQueue, err := backend.For("other-history-queue")
		require.NoError(t, err)
		require.NoError(t, otherQueue.GetProjectLogStore().Create(ctx, expected[0]))
		var actual []entity.ProjectLog
		bounds := storage.ProjectLogRange{Limit: 2}
		for {
			page, err := logs.List(ctx, 10, bounds)
			require.NoError(t, err)
			if len(page) == 0 {
				break
			}
			require.LessOrEqual(t, len(page), 2)
			actual = append(actual, page...)
			bounds.AfterProject = page[len(page)-1].Project
		}
		require.Equal(t, expected, actual)
		empty, err := logs.List(ctx, 11, storage.ProjectLogRange{Limit: 2})
		require.NoError(t, err)
		require.Empty(t, empty)
	})

	t.Run("immutable degrees and request-independent retention", func(t *testing.T) {
		_, err := logs.Get(ctx, opening.Project, opening.RequestID)
		require.ErrorIs(t, err, storage.ErrNotFound)
		green := entity.ProjectLog{Project: opening.Project, RequestID: int64(8), Degree: 0, TimestampMs: 500, StateSource: entity.ProjectStateSourceFact}
		report := opening
		report.RequestID = int64(10)
		report.TimestampMs = 2000
		report.Degree = 1
		recovery := report
		recovery.RequestID = int64(11)
		recovery.TimestampMs = 3000
		recovery.Degree = 0
		recovery.StateSource = entity.ProjectStateSourceRepositoryGreen
		reopened := opening
		reopened.RequestID = int64(12)
		reopened.FirstBrokenRequestID = int64(12)
		reopened.TimestampMs = 4000
		reopened.BrokenSinceMs = 4000
		for _, log := range []entity.ProjectLog{green, opening, report, recovery, reopened} {
			require.NoError(t, logs.Create(ctx, log))
			got, err := logs.Get(ctx, log.Project, log.RequestID)
			require.NoError(t, err)
			require.Equal(t, log, got)
			_, err = bound.GetRequestStore().Get(ctx, log.RequestID)
			require.ErrorIs(t, err, storage.ErrNotFound)
		}
		duplicate := report
		duplicate.Degree = 0.75
		duplicate.TimestampMs = 9000
		require.ErrorIs(t, logs.Create(ctx, duplicate), storage.ErrAlreadyExists)
		got, err := logs.Get(ctx, report.Project, report.RequestID)
		require.NoError(t, err)
		require.Equal(t, report, got)
		got, err = logs.Get(ctx, opening.Project, opening.RequestID)
		require.NoError(t, err)
		require.Equal(t, opening, got)
	})

	t.Run("state source changes do not create another observation", func(t *testing.T) {
		first := entity.ProjectLog{Project: "same-request", RequestID: int64(10), Degree: 0,
			TimestampMs: 2000, StateSource: entity.ProjectStateSourceFact}
		require.NoError(t, logs.Create(ctx, first))
		duplicate := first
		duplicate.StateSource = entity.ProjectStateSourceRepositoryGreen
		duplicate.TimestampMs = 3000
		require.ErrorIs(t, logs.Create(ctx, duplicate), storage.ErrAlreadyExists)
		got, err := logs.Get(ctx, first.Project, first.RequestID)
		require.NoError(t, err)
		require.Equal(t, first, got)
	})

	t.Run("binary keys and queue isolation", func(t *testing.T) {
		_, err := other.GetProjectLogStore().Get(ctx, opening.Project, opening.RequestID)
		require.ErrorIs(t, err, storage.ErrNotFound)
		independent := opening
		independent.Degree = 1
		require.NoError(t, other.GetProjectLogStore().Create(ctx, independent))
		got, err := logs.Get(ctx, opening.Project, opening.RequestID)
		require.NoError(t, err)
		require.Equal(t, opening, got)
		for _, project := range []string{"Service", "service ", strings.Repeat("𐐷", 255)} {
			log := opening
			log.Project = project
			require.NoError(t, logs.Create(ctx, log))
			got, err := logs.Get(ctx, log.Project, log.RequestID)
			require.NoError(t, err)
			require.Equal(t, log, got)
		}
		maxID := opening
		maxID.Project = "max-id"
		maxID.RequestID = int64(9223372036854775807)
		maxID.FirstBrokenRequestID = maxID.RequestID
		require.NoError(t, logs.Create(ctx, maxID))
		got, err = logs.Get(ctx, maxID.Project, maxID.RequestID)
		require.NoError(t, err)
		require.Equal(t, maxID, got)
	})

	t.Run("concurrent duplicate preserves the winning payload", func(t *testing.T) {
		first := opening
		first.Project = "race"
		second := first
		second.Degree = 1
		second.TimestampMs = 2000
		second.BrokenSinceMs = 2000
		results := make(chan error, 2)
		for _, log := range []entity.ProjectLog{first, second} {
			go func(log entity.ProjectLog) { results <- logs.Create(ctx, log) }(log)
		}
		successes, duplicates := 0, 0
		for range 2 {
			err := <-results
			switch {
			case err == nil:
				successes++
			case errors.Is(err, storage.ErrAlreadyExists):
				duplicates++
			default:
				require.NoError(t, err)
			}
		}
		require.Equal(t, 1, successes)
		require.Equal(t, 1, duplicates)
		got, err := logs.Get(ctx, first.Project, first.RequestID)
		require.NoError(t, err)
		require.Contains(t, []entity.ProjectLog{first, second}, got)
	})
}
