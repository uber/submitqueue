// Copyright (c) 2025 Uber Technologies, Inc.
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

package controller

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/uber-go/tally"
	"github.com/uber/submitqueue/platform/base/change"
	"github.com/uber/submitqueue/platform/base/change/identity"
	changemock "github.com/uber/submitqueue/platform/base/change/mock"
	countermock "github.com/uber/submitqueue/platform/extension/counter/mock"

	queuepausenoop "github.com/uber/submitqueue/submitqueue/extension/queuepause/noop"
	requestcore "github.com/uber/submitqueue/submitqueue/gateway/core/request"
	"go.uber.org/mock/gomock"
	"go.uber.org/zap"
)

const customPinnedURI = "custom://changes.example.com/project/reviews/42/versions/7"
const customReviewURI = change.ReviewURI("custom://changes.example.com/project/reviews/42")

func TestLand_RejectsMissingGrammarBeforeReceiptOrCounter(t *testing.T) {
	for _, raw := range []string{"unknown://changes.example.com/project/review/42", "phab://review.example.com/D42/not-a-version", "github://github.example.com/team/repo/pull/42/short-sha"} {
		t.Run(raw, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			counter := countermock.NewMockCounter(ctrl)
			controller := newNoopLandController(t, ctrl, counter)
			request := testLandRequest("q")
			request.Change.URIs = []string{raw}
			result, err := controller.Land(context.Background(), request)
			require.Error(t, err)
			require.True(t, IsInvalidRequest(err))
			require.Empty(t, result.ID)
		})
	}
}

func TestLand_URIOnlyProducerUsesSharedCustomGrammar(t *testing.T) {
	ctrl := gomock.NewController(t)
	fixture := newControllerStorageFixture(ctrl)
	derived, err := change.NewIdentity(customPinnedURI, customReviewURI)
	require.NoError(t, err)
	grammar := changemock.NewMockURIParser(ctrl)
	grammar.EXPECT().ParseURI(customPinnedURI).Return(derived, nil).Times(2)
	parser, err := identity.New(map[string]change.URIParser{"custom": grammar})
	require.NoError(t, err)
	stores := fixture.newFactory(ctrl)
	materializer := requestcore.NewMaterializer(stores, requestcore.WithChangeURIParser(parser))
	counter := countermock.NewMockCounter(ctrl)
	counter.EXPECT().Next(gomock.Any(), "request").Return(int64(1), nil)
	counters := countermock.NewMockFactory(ctrl)
	counters.EXPECT().For(gomock.Any()).Return(counter, nil)
	controller := NewLandController(zap.NewNop().Sugar(), tally.NoopScope, counters, stores, materializer, noopQueueConfigStore(ctrl), queuepausenoop.New(), newTestRegistryWithNoopPublisher(t, ctrl))
	request := testLandRequest("q")
	request.Change.URIs = []string{customPinnedURI}
	result, err := controller.Land(context.Background(), request)
	require.NoError(t, err)
	require.Equal(t, "1", result.ID)
	require.Equal(t, []string{customPinnedURI}, fixture.summaries[result.ID].ChangeURIs)
}
