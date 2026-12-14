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
	"github.com/uber/submitqueue/stovepipe/entity"
	"github.com/uber/submitqueue/stovepipe/extension/sourcecontrol"
	sourcemock "github.com/uber/submitqueue/stovepipe/extension/sourcecontrol/mock"
	"github.com/uber/submitqueue/stovepipe/extension/storage"
	"go.uber.org/mock/gomock"
	"go.uber.org/zap"
)

func testNearestGreenProject(t *testing.T, ctx context.Context, factory mysqlFactory) {
	t.Helper()
	const queue = "monorepo/main"
	config := sourcecontrol.Config{QueueName: queue}
	ctrl := gomock.NewController(t)
	trunk := sourcemock.NewMockSourceControl(ctrl)
	lineage := "initial"
	positions := map[string]int64{"A": 1, "B": 2, "C": 3}
	trunk.EXPECT().TrunkPosition(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, uri string) (sourcecontrol.TrunkPosition, error) {
		if position, ok := positions[uri]; ok {
			return sourcecontrol.TrunkPosition{Lineage: lineage, Position: position}, nil
		}
		return sourcecontrol.TrunkPosition{}, sourcecontrol.ErrNotFound
	}).AnyTimes()
	sources := sourcemock.NewMockFactory(ctrl)
	sources.EXPECT().For(config).Return(trunk, nil).AnyTimes()
	lookup := controller.NewNearestGreenCommitController(zap.NewNop().Sugar(), tally.NoopScope, factory, sources)
	index := greenprojectindex.NewController(tally.NoopScope, factory, sources, "test")
	bound, err := factory.For(storage.Config{QueueName: queue})
	require.NoError(t, err)
	for _, request := range []entity.Request{
		{ID: "1", Queue: queue, URI: "B", State: entity.RequestStateFailed, Version: 1},
		{ID: "2", Queue: queue, URI: "C", State: entity.RequestStateSucceeded, Version: 1},
		{ID: "3", Queue: queue, URI: "D", State: entity.RequestStateSucceeded, Version: 1},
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
		{URI: "B", Project: "payments", Degree: entity.DegreeGreen, RequestID: "1", CreatedAt: 1},
		{URI: "B", Project: "search", Degree: entity.DegreeBroken, RequestID: "1", CreatedAt: 1},
		{URI: "B", Degree: entity.DegreePartial, RequestID: "1", CreatedAt: 1},
		{URI: "C", Project: "payments", Degree: entity.DegreeGreen, RequestID: "2", CreatedAt: 1},
		{URI: "C", Project: "search", Degree: entity.DegreeGreen, RequestID: "2", CreatedAt: 1},
	} {
		require.NoError(t, bound.GetValidationFactStore().Create(ctx, fact))
	}
	find := func(desired, project string) (entity.NearestGreenCommitResult, error) {
		return lookup.NearestGreenCommitThatIncludes(ctx, entity.NearestGreenCommitRequest{Queue: queue, DesiredCommitURI: desired, Project: project})
	}
	// Historical facts alone don't make the forward-only lookup return a match.
	result, err := find("A", "payments")
	require.NoError(t, err)
	require.Empty(t, result)
	// Index later heads first to exercise trunk order rather than write order.
	indexRequest("2")
	indexRequest("1")
	indexRequest("1")

	for _, tc := range []struct{ desired, project, head, requestID string }{
		{"A", "payments", "B", "1"},
		{"A", "search", "C", "2"},
		{"C", "payments", "C", "2"},
		{"B", "payments", "B", "1"},
		{"A", "billing", "", ""},
	} {
		result, err := find(tc.desired, tc.project)
		require.NoError(t, err)
		require.Equal(t, entity.NearestGreenCommitResult{CommitURI: tc.head, RequestID: tc.requestID}, result, "from %s for %s", tc.desired, tc.project)
	}
	position, err := trunk.TrunkPosition(ctx, "A")
	require.NoError(t, err)
	other, err := factory.For(storage.Config{QueueName: "another/main"})
	require.NoError(t, err)
	otherProjection := other.GetGreenProjectStore()
	uri, err := otherProjection.FindAtOrAfter(ctx, position.Lineage, "payments", position.Position)
	require.NoError(t, err)
	require.Empty(t, uri)

	// A fast-forward preserves all previously indexed matches.
	positions["E"] = 4
	result, err = find("A", "payments")
	require.NoError(t, err)
	require.Equal(t, entity.NearestGreenCommitResult{CommitURI: "B", RequestID: "1"}, result)

	// A rewrite starts an empty index, even for commits in the retained prefix.
	lineage = "rewrite"
	positions = map[string]int64{"A": 1, "B": 2, "D": 3}
	for _, project := range []string{"payments", "search"} {
		result, err := find("A", project)
		require.NoError(t, err)
		require.Empty(t, result)
	}
	_, err = find("C", "search")
	require.ErrorIs(t, err, sourcecontrol.ErrNotFound)

	// A new validation on the rewritten trunk becomes queryable immediately.
	require.NoError(t, bound.GetValidationFactStore().Create(ctx, entity.ValidationFact{
		URI: "D", Project: "search", Degree: entity.DegreeGreen, RequestID: "3", CreatedAt: 2,
	}))
	indexRequest("3")
	result, err = find("A", "search")
	require.NoError(t, err)
	require.Equal(t, entity.NearestGreenCommitResult{CommitURI: "D", RequestID: "3"}, result)
	// Restoring the original history must not restore the original lineage's rows.
	lineage = "restored"
	positions = map[string]int64{"A": 1, "B": 2, "C": 3}
	result, err = find("A", "payments")
	require.NoError(t, err)
	require.Empty(t, result)
}
