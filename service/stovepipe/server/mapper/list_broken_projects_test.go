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

func TestListBrokenProjectsMapping(t *testing.T) {
	require.Empty(t, ProtoToListBrokenProjectsRequest(nil))
	require.Equal(t, entity.ListBrokenProjectsRequest{Queue: "queue", PageSize: 10, PageToken: "token"}, ProtoToListBrokenProjectsRequest(&pb.ListBrokenProjectsRequest{Queue: "queue", PageSize: 10, PageToken: "token"}))
	result := entity.ListBrokenProjectsResult{Projects: []entity.ProjectSummary{
		{Project: "a", Degree: 0.5, RequestID: int64(10), ChangedAtMs: 2000, FirstBrokenRequestID: int64(9), BrokenSinceMs: 1000, Version: 2},
		{Project: "b", Degree: 1, RequestID: int64(11), ChangedAtMs: 3000, FirstBrokenRequestID: int64(11), BrokenSinceMs: 3000, Version: 1},
	}, NextPageToken: "next"}
	require.Equal(t, &pb.ListBrokenProjectsResponse{Projects: []*pb.ProjectSummary{
		{Project: "a", Degree: 0.5, RequestId: int64(10), ChangedAtMs: 2000, FirstBrokenRequestId: int64(9), BrokenSinceMs: 1000},
		{Project: "b", Degree: 1, RequestId: int64(11), ChangedAtMs: 3000, FirstBrokenRequestId: int64(11), BrokenSinceMs: 3000},
	}, NextPageToken: "next"}, ListBrokenProjectsResultToProto(result))
	require.Empty(t, ListBrokenProjectsResultToProto(entity.ListBrokenProjectsResult{}).GetProjects())
}
