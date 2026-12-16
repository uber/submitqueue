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

package mapper

import (
	"testing"

	"github.com/stretchr/testify/require"
	pb "github.com/uber/submitqueue/api/stovepipe/protopb"
	"github.com/uber/submitqueue/stovepipe/entity"
)

func TestProjectHistoryMapping(t *testing.T) {
	require.Empty(t, ProtoToListProjectHistoryRequest(nil))
	require.Equal(t, entity.ListProjectHistoryRequest{Queue: "queue", Project: "service", PageSize: 2, PageToken: "token"}, ProtoToListProjectHistoryRequest(&pb.ListProjectHistoryRequest{Queue: "queue", Project: "service", PageSize: 2, PageToken: "token"}))
	for _, req := range []*pb.ListProjectHistoryRequest{
		{AcceptedLowerBound: &pb.ListProjectHistoryRequest_AcceptedAtOrAfterMs{}},
		{AcceptedUpperBound: &pb.ListProjectHistoryRequest_AcceptedBeforeMs{}},
		{AcceptedLowerBound: &pb.ListProjectHistoryRequest_AcceptedAtOrAfterMs{AcceptedAtOrAfterMs: 100}, AcceptedUpperBound: &pb.ListProjectHistoryRequest_AcceptedBeforeMs{AcceptedBeforeMs: 400}},
	} {
		got := ProtoToListProjectHistoryRequest(req)
		require.Equal(t, req.GetAcceptedLowerBound() != nil, got.HasAcceptedAtOrAfterMs)
		require.Equal(t, req.GetAcceptedUpperBound() != nil, got.HasAcceptedBeforeMs)
		require.Equal(t, req.GetAcceptedAtOrAfterMs(), got.AcceptedAtOrAfterMs)
		require.Equal(t, req.GetAcceptedBeforeMs(), got.AcceptedBeforeMs)
	}
	result := entity.ListProjectHistoryResult{Entries: []entity.ProjectLog{
		{Project: "service", RequestID: int64(10), TimestampMs: 200, StateSource: entity.ProjectStateSourceRepositoryGreen, FirstBrokenRequestID: int64(9), BrokenSinceMs: 100},
		{Project: "service", RequestID: int64(9), Degree: 0.5, TimestampMs: 100, StateSource: entity.ProjectStateSourceFact, FirstBrokenRequestID: int64(9), BrokenSinceMs: 100},
	}, NextPageToken: "next", AcceptedAtOrAfterMs: 100, AcceptedBeforeMs: 400}
	require.Equal(t, &pb.ListProjectHistoryResponse{Entries: []*pb.ProjectHistoryEntry{
		{Project: "service", RequestId: int64(10), TimestampMs: 200, StateSource: "repository_green", FirstBrokenRequestId: int64(9), BrokenSinceMs: 100},
		{Project: "service", RequestId: int64(9), Degree: 0.5, TimestampMs: 100, StateSource: "project_fact", FirstBrokenRequestId: int64(9), BrokenSinceMs: 100},
	}, NextPageToken: "next", AcceptedAtOrAfterMs: 100, AcceptedBeforeMs: 400}, ListProjectHistoryResultToProto(result))
	require.Empty(t, ListProjectHistoryResultToProto(entity.ListProjectHistoryResult{}).GetEntries())
}
