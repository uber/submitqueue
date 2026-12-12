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
	"strings"

	"github.com/uber/submitqueue/platform/base/change"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/uber/submitqueue/submitqueue/entity"

	"github.com/uber/submitqueue/submitqueue/extension/storage"

	requestcore "github.com/uber/submitqueue/submitqueue/gateway/core/request"
)

func (s *StorageContractSuite) TestStorage_ReviewRequestByteExactKeys() {
	queue := "logical-byte-keys"
	store := s.forGatewayQueue(queue).GetReviewRequestStore()
	upper := entity.ReviewRequest{Queue: queue, ReviewURI: "github://github.example.com/Team/Repo/pull/1", ReceivedAtMs: 200, RequestID: "9"}
	ten := upper
	ten.RequestID = "10"
	lower := upper
	lower.ReviewURI = "github://github.example.com/team/repo/pull/1"
	pin := upper
	pin.ChangeURI = string(pin.ReviewURI) + "/" + strings.Repeat("a", 40)
	for _, mapping := range []entity.ReviewRequest{upper, ten, lower, pin} {
		require.NoError(s.T(), store.Create(s.ctx, mapping))
		require.ErrorIs(s.T(), store.Create(s.ctx, mapping), storage.ErrAlreadyExists)
	}
	bounds := storage.ReviewRequestRange{ReviewURI: upper.ReviewURI, ReceivedBeforeMs: 300, Limit: 10}
	got, err := store.List(s.ctx, bounds)
	require.NoError(s.T(), err)
	assert.Equal(s.T(), []entity.ReviewRequest{upper, ten}, got)
	bounds.Before = storage.RequestReceiptCursor{ReceivedAtMs: 200, RequestID: "9"}
	got, err = store.List(s.ctx, bounds)
	require.NoError(s.T(), err)
	assert.Equal(s.T(), []entity.ReviewRequest{ten}, got)
	bounds.Before = storage.RequestReceiptCursor{}
	bounds.ChangeURI = pin.ChangeURI
	got, err = store.List(s.ctx, bounds)
	require.NoError(s.T(), err)
	assert.Equal(s.T(), []entity.ReviewRequest{pin}, got)
	foreign := s.forGatewayQueue("logical-byte-keys-other").GetReviewRequestStore()
	require.Error(s.T(), foreign.Create(s.ctx, upper))
	got, err = foreign.List(s.ctx, bounds)
	require.NoError(s.T(), err)
	assert.Empty(s.T(), got)
}

func (s *StorageContractSuite) TestStorage_LogicalChangeMappingMaterialization() {
	queue := "logical-materialization"
	logical := "phab://review.example.com/D123"
	stores := s.forGatewayQueue(queue)
	summary := entity.RequestSummary{Queue: queue, RequestID: "7", ReceivedAtMs: 100, Status: entity.RequestStatusAccepting, StatusTimestampMs: 100, Version: 1, ChangeURIs: []string{logical + "/1", logical + "/1?sq-fake=example", logical + "/2"}}
	require.NoError(s.T(), stores.GetRequestSummaryStore().Create(s.ctx, summary))
	materializer := requestcore.NewMaterializer(s.gatewayFactory)
	log := entity.RequestLog{Queue: queue, RequestID: "7", TimestampMs: 200, Type: entity.RequestLogTypeStatus, Status: entity.RequestStatusAccepted}
	require.NoError(s.T(), materializer.PersistLog(s.ctx, log))
	require.NoError(s.T(), materializer.PersistLog(s.ctx, log))
	for _, version := range []string{"", logical + "/1", logical + "/1?sq-fake=example", logical + "/2"} {
		got, err := stores.GetReviewRequestStore().List(s.ctx, storage.ReviewRequestRange{ReviewURI: change.ReviewURI(logical), ChangeURI: version, ReceivedBeforeMs: 300, Limit: 10})
		require.NoError(s.T(), err)
		assert.Equal(s.T(), []entity.ReviewRequest{{Queue: queue, ReviewURI: change.ReviewURI(logical), ChangeURI: version, ReceivedAtMs: 100, RequestID: "7"}}, got)
	}
}
