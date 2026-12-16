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
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/uber-go/tally"
	"github.com/uber/submitqueue/stovepipe/controller"
	"github.com/uber/submitqueue/stovepipe/entity"
	"github.com/uber/submitqueue/stovepipe/extension/storage"
	"go.uber.org/zap"
)

func testProjectHistory(t *testing.T, ctx context.Context, factory storage.Factory) {
	const queue = "project-history-reading"
	stores, err := factory.For(storage.Config{QueueName: queue})
	require.NoError(t, err)
	tracker := newProjectHistoryTracker(t, factory, queue)
	for i, id := range []string{"8", "9", "10", "11"} {
		at := []int64{99, 100, 100, 200}[i]
		projects := map[string]float64{"alpha": 0, "test": 1, "zeta": 0}
		if i >= 2 {
			projects = map[string]float64{"test": 0}
		}
		seedProjectHistoryRequest(t, ctx, stores, queue, id, at, projects)
		require.NoError(t, processProjectHistoryRequest(t, ctx, tracker, queue, id))
	}
	var want []entity.ProjectLog
	for _, project := range []string{"alpha", "test", "zeta"} {
		log, err := stores.GetProjectLogStore().Get(ctx, project, "9")
		require.NoError(t, err)
		want = append(want, log)
	}
	log, err := stores.GetProjectLogStore().Get(ctx, "test", "10")
	require.NoError(t, err)
	want = append(want, log)
	// Healthy requests must not consume the history inspection budget.
	for i := range 201 {
		require.NoError(t, stores.GetRequestAcceptanceStore().Create(ctx, entity.RequestAcceptance{
			Queue: queue, RequestID: strconv.Itoa(1000 + i), AcceptedAtMs: 150}))
	}
	reader := controller.NewListProjectHistoryController(zap.NewNop().Sugar(), tally.NoopScope, factory, []string{queue})
	for _, test := range []struct {
		name, project string
		want          []entity.ProjectLog
	}{
		{"unfiltered", "", want},
		{"specific project", "test", []entity.ProjectLog{want[1], want[3]}},
		{"another project", "alpha", want[:1]},
	} {
		t.Run(test.name, func(t *testing.T) {
			for _, pageSize := range []int32{1, 2, 200} {
				t.Run(strconv.Itoa(int(pageSize)), func(t *testing.T) {
					req := entity.ListProjectHistoryRequest{Queue: queue, Project: test.project, PageSize: pageSize,
						HasAcceptedAtOrAfterMs: true, AcceptedAtOrAfterMs: 100, HasAcceptedBeforeMs: true, AcceptedBeforeMs: 200}
					var got []entity.ProjectLog
					for calls := 0; ; calls++ {
						require.LessOrEqual(t, calls, len(test.want))
						page, err := reader.ListProjectHistory(ctx, req)
						require.NoError(t, err)
						require.NotEmpty(t, page.Entries)
						require.LessOrEqual(t, len(page.Entries), int(req.PageSize))
						require.EqualValues(t, 100, page.AcceptedAtOrAfterMs)
						require.EqualValues(t, 200, page.AcceptedBeforeMs)
						got = append(got, page.Entries...)
						if page.NextPageToken == "" {
							break
						}
						req.PageToken = page.NextPageToken
						req.PageSize = 2
						req.HasAcceptedAtOrAfterMs, req.HasAcceptedBeforeMs = false, false
					}
					require.Equal(t, test.want, got)
				})
			}
		})
	}
	t.Run("case-sensitive missing project", func(t *testing.T) {
		caseMismatch, err := reader.ListProjectHistory(ctx, entity.ListProjectHistoryRequest{Queue: queue, Project: "Alpha",
			HasAcceptedAtOrAfterMs: true, AcceptedAtOrAfterMs: 100, HasAcceptedBeforeMs: true, AcceptedBeforeMs: 200})
		require.NoError(t, err)
		require.Empty(t, caseMismatch.Entries)
		require.Empty(t, caseMismatch.NextPageToken)
	})
	t.Run("unrelated project observations", func(t *testing.T) {
		// Other projects' observations must not consume a specified project's budget.
		for i := range 201 {
			id := strconv.Itoa(2000 + i)
			seedProjectHistoryRequest(t, ctx, stores, queue, id, 150, map[string]float64{"unrelated": 0})
			require.NoError(t, processProjectHistoryRequest(t, ctx, tracker, queue, id))
		}
		page, err := reader.ListProjectHistory(ctx, entity.ListProjectHistoryRequest{Queue: queue, Project: "test",
			HasAcceptedAtOrAfterMs: true, AcceptedAtOrAfterMs: 100, HasAcceptedBeforeMs: true, AcceptedBeforeMs: 200})
		require.NoError(t, err)
		require.Equal(t, []entity.ProjectLog{want[1], want[3]}, page.Entries)
		require.Empty(t, page.NextPageToken)
	})
}
