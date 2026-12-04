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
	"fmt"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/uber-go/tally"
	"github.com/uber/submitqueue/stovepipe/core/projectstate"
	"github.com/uber/submitqueue/stovepipe/entity"
	"github.com/uber/submitqueue/stovepipe/extension/storage"
)

func testProjectSummaryMaterialization(t *testing.T, ctx context.Context, factory storage.Factory) {
	t.Helper()
	for n, order := range [][]string{{"101", "104", "105", "106"}, {"106", "101", "105", "104"}, {"106", "105", "104", "101"}} {
		queue := fmt.Sprintf("project-state/%d", n)
		stores, err := factory.For(storage.Config{QueueName: queue})
		require.NoError(t, err)
		require.NoError(t, stores.GetQueueStore().Create(ctx, entity.Queue{Name: queue, Version: 1}))
		materializer := projectstate.NewMaterializer(tally.NoopScope)
		for _, requestID := range order {
			number, err := strconv.ParseInt(requestID, 10, 64)
			require.NoError(t, err)
			request := entity.Request{ID: requestID, Queue: queue, URI: "git://repo/" + requestID, State: entity.RequestStateFailed}
			degree := 1.0
			if requestID == "104" {
				degree = 0
			}
			require.NoError(t, stores.GetValidationFactStore().Create(ctx, entity.ValidationFact{Project: "service", URI: request.URI, RequestID: requestID, Degree: degree, CreatedAt: number * 1000}))
			require.NoError(t, materializer.MaterializeRequest(ctx, stores, request))
		}
		summary, err := stores.GetProjectSummaryStore().Get(ctx, "service")
		require.NoError(t, err)
		require.Equal(t, "106", summary.RequestID)
		require.Equal(t, "104", summary.LastGreenRequestID)
		require.Equal(t, "105", summary.FirstBrokenRequestID)
		require.EqualValues(t, 105000, summary.BrokenSinceMs)
	}
	queue := "project-state/repository"
	stores, err := factory.For(storage.Config{QueueName: queue})
	require.NoError(t, err)
	require.NoError(t, stores.GetQueueStore().Create(ctx, entity.Queue{Name: queue, Version: 1}))
	materializer := projectstate.NewMaterializer(tally.NoopScope)
	for _, requestID := range []string{"101", "106", "105"} {
		number, err := strconv.ParseInt(requestID, 10, 64)
		require.NoError(t, err)
		request := entity.Request{ID: requestID, Queue: queue, URI: "git://repo/" + requestID}
		require.NoError(t, stores.GetValidationFactStore().Create(ctx, entity.ValidationFact{Project: "service", URI: request.URI, RequestID: requestID, Degree: 1, CreatedAt: number * 1000}))
		require.NoError(t, materializer.MaterializeRequest(ctx, stores, request))
	}
	require.NoError(t, stores.GetQueueStore().Update(ctx, entity.Queue{Name: queue, LastGreenRequestID: "104", LastGreenURI: "git://repo/104"}, 1, 2))
	require.NoError(t, materializer.MaterializeRequest(ctx, stores, entity.Request{ID: "106", Queue: queue, URI: "git://repo/106"}))
	summary, err := stores.GetProjectSummaryStore().Get(ctx, "service")
	require.NoError(t, err)
	require.Equal(t, "106", summary.RequestID)
	require.Equal(t, "105", summary.FirstBrokenRequestID)
	require.EqualValues(t, 105000, summary.BrokenSinceMs)
	index := stores.GetBrokenProjectStore()
	entries, err := index.List(ctx, storage.BrokenProjectRange{AfterRequestID: "104", Limit: 10})
	require.NoError(t, err)
	require.Equal(t, []entity.BrokenProject{{Project: "service", RequestID: "106"}}, entries)
	require.NoError(t, stores.GetQueueStore().Update(ctx, entity.Queue{Name: queue, LastGreenRequestID: "107", LastGreenURI: "git://repo/107"}, 2, 3))
	entries, err = index.List(ctx, storage.BrokenProjectRange{AfterRequestID: "107", Limit: 10})
	require.NoError(t, err)
	require.Empty(t, entries)
	summary, err = stores.GetProjectSummaryStore().Get(ctx, "service")
	require.NoError(t, err)
	require.Equal(t, "106", summary.RequestID)
	require.EqualValues(t, 1, summary.Degree)

}
