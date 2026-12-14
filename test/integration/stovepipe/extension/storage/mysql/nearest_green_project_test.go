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
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/uber-go/tally"
	entityqueue "github.com/uber/submitqueue/platform/base/messagequeue"
	consumermock "github.com/uber/submitqueue/platform/consumer/mock"
	"github.com/uber/submitqueue/stovepipe/controller"
	"github.com/uber/submitqueue/stovepipe/controller/greenprojectindex"
	stovepipemq "github.com/uber/submitqueue/stovepipe/core/messagequeue"
	"github.com/uber/submitqueue/stovepipe/core/requestlog"
	"github.com/uber/submitqueue/stovepipe/entity"
	"github.com/uber/submitqueue/stovepipe/extension/sourcecontrol"
	sourcemock "github.com/uber/submitqueue/stovepipe/extension/sourcecontrol/mock"
	"github.com/uber/submitqueue/stovepipe/extension/storage"
	"go.uber.org/mock/gomock"
	"go.uber.org/zap"
)

func testNearestGreenProject(t *testing.T, ctx context.Context, factory storage.Factory) {
	t.Helper()
	const (
		queue   = "green-lookup/main"
		changeA = "revision://repository/main/1001"
		changeB = "revision://repository/main/1002"
		changeC = "revision://repository/main/1003"
		changeD = "revision://repository/main/1004"
		changeE = "revision://repository/main/1005"
	)
	config := sourcecontrol.Config{QueueName: queue}
	ctrl := gomock.NewController(t)
	trunk := sourcemock.NewMockSourceControl(ctrl)
	lineage := "initial"
	positions := map[string]int64{changeA: 1, changeB: 2, changeC: 3}
	trunk.EXPECT().TrunkPosition(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, uri string) (sourcecontrol.TrunkPosition, error) {
		if position, ok := positions[uri]; ok {
			return sourcecontrol.TrunkPosition{Lineage: lineage, Position: position}, nil
		}
		return sourcecontrol.TrunkPosition{}, sourcecontrol.ErrNotFound
	}).AnyTimes()
	sources := sourcemock.NewMockFactory(ctrl)
	sources.EXPECT().For(config).Return(trunk, nil).AnyTimes()
	lookup := controller.NewNearestGreenChangeController(zap.NewNop().Sugar(), tally.NoopScope, factory, sources, []string{queue})
	index := greenprojectindex.NewController(tally.NoopScope, factory, sources, requestlog.NewMaterializer(tally.NoopScope), "test")
	bound, err := factory.For(storage.Config{QueueName: queue})
	require.NoError(t, err)
	for _, request := range []entity.Request{
		{ID: "1", Queue: queue, URI: changeB, State: entity.RequestStateFailed, Version: 1},
		{ID: "2", Queue: queue, URI: changeC, State: entity.RequestStateSucceeded, Version: 1},
		{ID: "3", Queue: queue, URI: changeD, State: entity.RequestStateSucceeded, Version: 1},
	} {
		require.NoError(t, bound.GetRequestStore().Create(ctx, request))
	}
	indexRequest := func(requestID string) {
		t.Helper()
		payload, err := stovepipemq.Marshal(&stovepipemq.GreenProjectIndex{QueueName: queue, RequestId: requestID})
		require.NoError(t, err)
		delivery := consumermock.NewMockDelivery(ctrl)
		delivery.EXPECT().Message().Return(entityqueue.Message{Tenant: queue, PartitionKey: requestID, Payload: payload})
		require.NoError(t, index.Process(ctx, delivery))
	}
	for _, fact := range []entity.ValidationFact{
		{URI: changeB, Project: "payments", Degree: entity.DegreeGreen, RequestID: "1", CreatedAt: 1},
		{URI: changeB, Project: "search", Degree: entity.DegreeBroken, RequestID: "1", CreatedAt: 1},
		{URI: changeB, Degree: entity.DegreePartial, RequestID: "1", CreatedAt: 1},
		{URI: changeC, Project: "payments", Degree: entity.DegreeGreen, RequestID: "2", CreatedAt: 1},
		{URI: changeC, Project: "search", Degree: entity.DegreeGreen, RequestID: "2", CreatedAt: 1},
	} {
		require.NoError(t, bound.GetValidationFactStore().Create(ctx, fact))
	}
	find := func(desired, project string) (entity.NearestGreenChangeResult, error) {
		return lookup.GetNearestGreenChange(ctx, entity.NearestGreenChangeRequest{Queue: queue, ChangeURI: desired, Project: project})
	}
	// Historical facts alone don't make the forward-only lookup return a match.
	result, err := find(changeA, "payments")
	require.NoError(t, err)
	require.Empty(t, result)
	// Index later heads first to exercise trunk order rather than write order.
	indexRequest("2")
	indexRequest("1")
	indexRequest("1")

	logs, err := bound.GetRequestLogStore().List(ctx, "1")
	require.NoError(t, err)
	require.Len(t, logs, 1, "replaying the same lineage must not append another event")
	require.Equal(t, entity.RequestEventGreenProjectIndexFinished, logs[0].Event)
	require.Equal(t, map[string]string{
		requestlog.MetadataKeyGreenProjectIndexOutcome:      "indexed",
		requestlog.MetadataKeyGreenProjectIndexLineage:      lineage,
		requestlog.MetadataKeyGreenProjectIndexCoveredCount: "1",
	}, logs[0].Metadata)

	for _, tc := range []struct{ desired, project, head, requestID string }{
		{changeA, "payments", changeB, "1"},
		{changeA, "search", changeC, "2"},
		{changeC, "payments", changeC, "2"},
		{changeB, "payments", changeB, "1"},
		{changeA, "billing", "", ""},
	} {
		result, err := find(tc.desired, tc.project)
		require.NoError(t, err)
		require.Equal(t, entity.NearestGreenChangeResult{ChangeURI: tc.head, RequestID: tc.requestID}, result, "from %s for %s", tc.desired, tc.project)
	}
	position, err := trunk.TrunkPosition(ctx, changeA)
	require.NoError(t, err)
	other, err := factory.For(storage.Config{QueueName: "another/main"})
	require.NoError(t, err)
	otherProjection := other.GetGreenProjectStore()
	uri, err := otherProjection.FindAtOrAfter(ctx, position.Lineage, "payments", position.Position)
	require.NoError(t, err)
	require.Empty(t, uri)

	// A fast-forward preserves all previously indexed matches.
	positions[changeE] = 4
	result, err = find(changeA, "payments")
	require.NoError(t, err)
	require.Equal(t, entity.NearestGreenChangeResult{ChangeURI: changeB, RequestID: "1"}, result)

	// A rewrite starts an empty index, even for commits in the retained prefix.
	lineage = "rewrite"
	positions = map[string]int64{changeA: 1, changeB: 2, changeD: 3}
	for _, project := range []string{"payments", "search"} {
		result, err := find(changeA, project)
		require.NoError(t, err)
		require.Empty(t, result)
	}
	_, err = find(changeC, "search")
	require.ErrorIs(t, err, sourcecontrol.ErrNotFound)

	// A new validation on the rewritten trunk becomes queryable immediately.
	require.NoError(t, bound.GetValidationFactStore().Create(ctx, entity.ValidationFact{
		URI: changeD, Project: "search", Degree: entity.DegreeGreen, RequestID: "3", CreatedAt: 2,
	}))
	indexRequest("3")
	result, err = find(changeA, "search")
	require.NoError(t, err)
	require.Equal(t, entity.NearestGreenChangeResult{ChangeURI: changeD, RequestID: "3"}, result)
	// Restoring the original history must not restore the original lineage's rows.
	lineage = "restored"
	positions = map[string]int64{changeA: 1, changeB: 2, changeC: 3}
	result, err = find(changeA, "payments")
	require.NoError(t, err)
	require.Empty(t, result)
}
