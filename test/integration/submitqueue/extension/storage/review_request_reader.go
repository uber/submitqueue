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

package storage

import (
	"fmt"
	"strings"

	"github.com/uber/submitqueue/platform/base/change"
	"github.com/uber/submitqueue/platform/base/change/reviewuri"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/uber-go/tally"
	"github.com/uber/submitqueue/submitqueue/entity"
	qcmock "github.com/uber/submitqueue/submitqueue/extension/queueconfig/mock"
	"github.com/uber/submitqueue/submitqueue/gateway/controller"
	requestcore "github.com/uber/submitqueue/submitqueue/gateway/core/request"
	"go.uber.org/mock/gomock"
	"go.uber.org/zap"
)

func (s *StorageContractSuite) TestStorage_ReviewMaterializationAndRead() {
	queue := "logical-history"
	logical := "github://github.example.com/team/repo/pull/1"
	stores := s.forGatewayQueue(queue)
	materializer := requestcore.NewMaterializer(s.gatewayFactory)
	shaA, shaB := strings.Repeat("a", 40), strings.Repeat("b", 40)
	inputs := []struct {
		id, version string
		received    int64
	}{{"1", shaA, 100}, {"10", shaB, 200}, {"9", shaB, 200}}
	for _, input := range inputs {
		summary := entity.RequestSummary{Queue: queue, RequestID: input.id, ReceivedAtMs: input.received, Status: entity.RequestStatusAccepting, StatusTimestampMs: input.received, Version: 1, ChangeURIs: []string{logical + "/" + input.version}}
		require.NoError(s.T(), stores.GetRequestSummaryStore().Create(s.ctx, summary))
		log := entity.RequestLog{Queue: queue, RequestID: input.id, TimestampMs: 300, Type: entity.RequestLogTypeStatus, Status: entity.RequestStatusAccepted}
		require.NoError(s.T(), materializer.PersistLog(s.ctx, log))
		require.NoError(s.T(), materializer.PersistLog(s.ctx, log))
	}
	configs := qcmock.NewMockStore(gomock.NewController(s.T()))
	configs.EXPECT().Get(gomock.Any(), queue).Return(entity.QueueConfig{Name: queue}, nil).AnyTimes()
	reader := controller.NewReviewRequestsController(zap.NewNop().Sugar(), tally.NoopScope, s.gatewayFactory, configs, reviewuri.Builtins())
	first, err := reader.ListReviewRequests(s.ctx, entity.ListReviewRequestsRequest{Queue: queue, ReviewURI: change.ReviewURI(logical), PageSize: 2})
	require.NoError(s.T(), err)
	require.Len(s.T(), first.Requests, 2)
	assert.Equal(s.T(), "9", first.Requests[0].RequestID)
	assert.Equal(s.T(), "10", first.Requests[1].RequestID)
	assert.True(s.T(), first.IndexedOnly)
	require.NotEmpty(s.T(), first.NextPageToken)
	last, err := reader.ListReviewRequests(s.ctx, entity.ListReviewRequestsRequest{Queue: queue, ReviewURI: change.ReviewURI(logical), PageSize: 2, PageToken: first.NextPageToken})
	require.NoError(s.T(), err)
	require.Len(s.T(), last.Requests, 1)
	assert.Equal(s.T(), "1", last.Requests[0].RequestID)
	assert.Empty(s.T(), last.NextPageToken)
	pinned, err := reader.ListReviewRequests(s.ctx, entity.ListReviewRequestsRequest{Queue: queue, ReviewURI: change.ReviewURI(logical), ChangeURI: logical + "/" + shaB})
	require.NoError(s.T(), err)
	assert.Len(s.T(), pinned.Requests, 2)
	exact := controller.NewRequestSummaryController(zap.NewNop().Sugar(), tally.NoopScope, s.gatewayFactory)
	original, err := exact.GetRequestSummaryByChangeURI(s.ctx, entity.GetRequestSummaryByChangeURIRequest{Queue: queue, ChangeURI: logical + "/" + shaB})
	require.NoError(s.T(), err)
	assert.Equal(s.T(), original, pinned.Requests)
}

func (s *StorageContractSuite) TestStorage_GitReviewIsExactOriginalChangeURI() {
	queue := "review-git-history"
	ref := "git://git.example.com/team/repo/refs%2Fheads%2Ffeature%252Fname/"
	inputs := []struct{ id, uri string }{
		{"1", ref + strings.Repeat("a", 40) + "?sq-files=example.go"},
		{"2", ref + strings.Repeat("b", 40) + "?sq-files=example.go"},
		{"3", ref + strings.Repeat("a", 40)},
		{"4", "git://git.example.com/team/repo/refs%2Fheads%2Ffeature%2Fname/" + strings.Repeat("a", 40)},
	}
	stores := s.forGatewayQueue(queue)
	materializer := requestcore.NewMaterializer(s.gatewayFactory)
	for _, input := range inputs {
		summary := entity.RequestSummary{Queue: queue, RequestID: input.id, ReceivedAtMs: 100, Status: entity.RequestStatusAccepting, Version: 1, ChangeURIs: []string{input.uri}}
		require.NoError(s.T(), stores.GetRequestSummaryStore().Create(s.ctx, summary))
		require.NoError(s.T(), materializer.PersistLog(s.ctx, entity.RequestLog{Queue: queue, RequestID: input.id, TimestampMs: 200, Type: entity.RequestLogTypeStatus, Status: entity.RequestStatusAccepted}))
	}
	configs := qcmock.NewMockStore(gomock.NewController(s.T()))
	configs.EXPECT().Get(gomock.Any(), queue).Return(entity.QueueConfig{Name: queue}, nil).AnyTimes()
	reader := controller.NewReviewRequestsController(zap.NewNop().Sugar(), tally.NoopScope, s.gatewayFactory, configs, reviewuri.Builtins())
	for _, input := range inputs {
		for _, exact := range []string{"", input.uri} {
			got, err := reader.ListReviewRequests(s.ctx, entity.ListReviewRequestsRequest{Queue: queue, ReviewURI: change.ReviewURI(input.uri), ChangeURI: exact})
			require.NoError(s.T(), err)
			require.Len(s.T(), got.Requests, 1)
			assert.Equal(s.T(), input.id, got.Requests[0].RequestID)
			assert.True(s.T(), got.IndexedOnly)
		}
	}
}

// houseReviewURIParser represents an integration-owned provider grammar, not a metadata client.
type houseReviewURIParser struct{}

func (houseReviewURIParser) ParseReviewURI(raw string) (change.ReviewURI, error) {
	review, version, ok := strings.Cut(raw, "@")
	if !ok || (version != "v1" && version != "v2") {
		return "", fmt.Errorf("invalid submitted house URI")
	}
	if err := (houseReviewURIParser{}).ValidateReviewURI(change.ReviewURI(review)); err != nil {
		return "", err
	}
	return change.ReviewURI(review), nil
}
func (houseReviewURIParser) ValidateReviewURI(uri change.ReviewURI) error {
	if uri != "house://reviews/R7" && uri != "house://reviews/R8" {
		return fmt.Errorf("invalid house review URI")
	}
	return nil
}

func (s *StorageContractSuite) TestStorage_IntegrationOwnedReviewGrammarEndToEnd() {
	queue := "house-review-history"
	parser := reviewuri.New(map[string]change.ReviewURIParser{"house": houseReviewURIParser{}})
	stores := s.forGatewayQueue(queue)
	materializer := requestcore.NewMaterializer(s.gatewayFactory, requestcore.WithReviewURIParser(parser))
	inputs := []struct{ id, uri string }{{"1", "house://reviews/R7@v1"}, {"2", "house://reviews/R7@v2"}, {"3", "house://reviews/R8@v1"}}
	for _, input := range inputs {
		summary := entity.RequestSummary{Queue: queue, RequestID: input.id, ReceivedAtMs: 100, Status: entity.RequestStatusAccepting, Version: 1, ChangeURIs: []string{input.uri}}
		require.NoError(s.T(), stores.GetRequestSummaryStore().Create(s.ctx, summary))
		log := entity.RequestLog{Queue: queue, RequestID: input.id, TimestampMs: 200, Type: entity.RequestLogTypeStatus, Status: entity.RequestStatusAccepted}
		require.NoError(s.T(), materializer.PersistLog(s.ctx, log))
		require.NoError(s.T(), materializer.PersistLog(s.ctx, log))
	}
	configs := qcmock.NewMockStore(gomock.NewController(s.T()))
	configs.EXPECT().Get(gomock.Any(), queue).Return(entity.QueueConfig{Name: queue}, nil).AnyTimes()
	reader := controller.NewReviewRequestsController(zap.NewNop().Sugar(), tally.NoopScope, s.gatewayFactory, configs, parser)
	got, err := reader.ListReviewRequests(s.ctx, entity.ListReviewRequestsRequest{Queue: queue, ReviewURI: "house://reviews/R7", PageSize: 1})
	require.NoError(s.T(), err)
	require.Len(s.T(), got.Requests, 1)
	assert.Equal(s.T(), "2", got.Requests[0].RequestID)
	assert.True(s.T(), got.IndexedOnly)
	require.NotEmpty(s.T(), got.NextPageToken)
	next, err := reader.ListReviewRequests(s.ctx, entity.ListReviewRequestsRequest{Queue: queue, ReviewURI: "house://reviews/R7", PageSize: 1, PageToken: got.NextPageToken})
	require.NoError(s.T(), err)
	require.Len(s.T(), next.Requests, 1)
	assert.Equal(s.T(), "1", next.Requests[0].RequestID)
	assert.Empty(s.T(), next.NextPageToken)
	for _, input := range inputs {
		review, err := parser.ParseReviewURI(input.uri)
		require.NoError(s.T(), err)
		exact, err := reader.ListReviewRequests(s.ctx, entity.ListReviewRequestsRequest{Queue: queue, ReviewURI: review, ChangeURI: input.uri})
		require.NoError(s.T(), err)
		require.Len(s.T(), exact.Requests, 1)
		assert.Equal(s.T(), input.id, exact.Requests[0].RequestID)
		assert.True(s.T(), exact.IndexedOnly)
	}
	empty, err := reader.ListReviewRequests(s.ctx, entity.ListReviewRequestsRequest{Queue: queue, ReviewURI: "house://reviews/R8", ChangeURI: "house://reviews/R8@v2"})
	require.NoError(s.T(), err)
	assert.Empty(s.T(), empty.Requests)
	assert.True(s.T(), empty.IndexedOnly)
}
