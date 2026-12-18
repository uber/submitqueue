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
	"github.com/uber/submitqueue/stovepipe/core/issuelog"
	"github.com/uber/submitqueue/stovepipe/entity"
	"github.com/uber/submitqueue/stovepipe/extension/storage"
	"go.uber.org/zap"
)

func testIssueHistory(t *testing.T, ctx context.Context, factory storage.Factory) {
	const queue = "issue-history"
	stores, err := factory.For(storage.Config{QueueName: queue})
	require.NoError(t, err)
	materializer := issuelog.NewMaterializer(tally.NoopScope)
	record := func(requestID int64, acceptedAtMs int64, event entity.IssueEvent, issues []entity.BuildIssue) []entity.IssueHistoryEntry {
		t.Helper()
		buildID := "build/" + entity.FormatRequestID(requestID)
		require.NoError(t, stores.GetBuildStore().Create(ctx, entity.Build{
			ID: buildID, RequestID: requestID, Status: entity.BuildStatusFailed, Version: 1}))
		require.NoError(t, stores.GetRequestSummaryStore().Create(ctx, entity.RequestSummary{
			Queue: queue, RequestID: requestID, AcceptedAtMs: acceptedAtMs, Version: 1}))
		require.NoError(t, stores.GetRequestAcceptanceStore().Create(ctx, entity.RequestAcceptance{
			Queue: queue, RequestID: requestID, AcceptedAtMs: acceptedAtMs}))
		var entries []entity.IssueHistoryEntry
		for _, issue := range issues {
			log := entity.IssueLog{TaskID: issue.TaskID, UnitID: issue.UnitID, BuildID: buildID,
				Event: event, TimestampMs: 10000 - acceptedAtMs, FirstSeenBuildID: "build/8"}
			require.NoError(t, materializer.PersistLog(ctx, stores, log, log.FirstSeenBuildID))
			entries = append(entries, entity.IssueHistoryEntry{RequestID: requestID, Log: log})
		}
		return entries
	}
	issues := []entity.BuildIssue{{TaskID: "build"}, {TaskID: "test", UnitID: "a"}, {TaskID: "test", UnitID: "b"}}
	other := []entity.BuildIssue{{TaskID: "other"}}
	record(8, 99, entity.IssueEventOpened, append(append([]entity.BuildIssue{}, issues...), other...))
	older := record(9, 100, entity.IssueEventReported, issues)
	want := append(record(10, 100, entity.IssueEventReported, issues[1:2]), older...)
	record(11, 200, entity.IssueEventClosed, issues[1:2])
	// More healthy requests than the history inspection budget must not hide older updates.
	for i := range 201 {
		require.NoError(t, stores.GetRequestAcceptanceStore().Create(ctx, entity.RequestAcceptance{
			Queue: queue, RequestID: int64(1000 + i), AcceptedAtMs: 150}))
	}
	reader := controller.NewListIssueHistoryController(zap.NewNop().Sugar(), tally.NoopScope, factory, []string{queue})
	for _, test := range []struct {
		name, task, unit string
		want             []entity.IssueHistoryEntry
	}{
		{"unfiltered", "", "", want},
		{"exact issue", "test", "a", []entity.IssueHistoryEntry{want[0], want[2]}},
		{"task-wide issue", "build", "", want[1:2]},
	} {
		t.Run(test.name, func(t *testing.T) {
			for _, pageSize := range []int32{1, 2, 200} {
				t.Run(strconv.Itoa(int(pageSize)), func(t *testing.T) {
					req := entity.ListIssueHistoryRequest{Queue: queue, TaskID: test.task, UnitID: test.unit, PageSize: pageSize,
						HasAcceptedAtOrAfterMs: true, AcceptedAtOrAfterMs: 100, HasAcceptedBeforeMs: true, AcceptedBeforeMs: 200}
					var got []entity.IssueHistoryEntry
					for calls := 0; ; calls++ {
						require.LessOrEqual(t, calls, len(test.want))
						page, err := reader.ListIssueHistory(ctx, req)
						require.NoError(t, err)
						require.NotEmpty(t, page.Events)
						require.LessOrEqual(t, len(page.Events), int(req.PageSize))
						require.EqualValues(t, 100, page.AcceptedAtOrAfterMs)
						require.EqualValues(t, 200, page.AcceptedBeforeMs)
						got = append(got, page.Events...)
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
	// Updates to a different issue must not consume the specified issue's inspection budget either.
	for i := range 201 {
		record(int64(2000+i), 150, entity.IssueEventReported, other)
	}
	page, err := reader.ListIssueHistory(ctx, entity.ListIssueHistoryRequest{Queue: queue, TaskID: "test", UnitID: "a",
		HasAcceptedAtOrAfterMs: true, AcceptedAtOrAfterMs: 100, HasAcceptedBeforeMs: true, AcceptedBeforeMs: 200})
	require.NoError(t, err)
	require.Equal(t, []entity.IssueHistoryEntry{want[0], want[2]}, page.Events)
	require.Empty(t, page.NextPageToken)
}
