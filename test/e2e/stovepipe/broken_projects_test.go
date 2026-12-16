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

package e2e_test

import (
	"github.com/stretchr/testify/require"
	pb "github.com/uber/submitqueue/api/stovepipe/protopb"
	"github.com/uber/submitqueue/stovepipe/entity"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

const brokenProjectsQueue = "e2e-stovepipe/broken-projects"

func (s *StovepipeE2ESuite) TestListBrokenProjects() {
	t := s.T()
	stores, err := s.appStorage.For(brokenProjectsQueue)
	require.NoError(t, err)
	for _, summary := range []entity.ProjectSummary{
		{Project: "a", Degree: 0, RequestID: int64(10), ChangedAtMs: 2000, Version: 2},
		{Project: "b", Degree: 1, RequestID: int64(10), ChangedAtMs: 2000, FirstBrokenRequestID: int64(10), BrokenSinceMs: 2000, Version: 2},
		{Project: "c", Degree: 0.5, RequestID: int64(10), ChangedAtMs: 2000, FirstBrokenRequestID: int64(9), BrokenSinceMs: 1000, Version: 2},
		{Project: "d", Degree: 1, RequestID: int64(10), ChangedAtMs: 2000, FirstBrokenRequestID: int64(9), BrokenSinceMs: 1000, Version: 2},
		{Project: "e", Degree: 0.25, RequestID: int64(10), ChangedAtMs: 2000, FirstBrokenRequestID: int64(9), BrokenSinceMs: 1000, Version: 2},
	} {
		require.NoError(t, stores.GetProjectSummaryStore().Create(s.ctx, summary))
		opening := summary.FirstBrokenRequestID
		if summary.Project == "a" || summary.Project == "b" {
			opening = 9
		}
		require.NoError(t, stores.GetBrokenProjectStore().Create(s.ctx, entity.BrokenProject{Project: summary.Project, FirstBrokenRequestID: opening}))
	}
	first, err := s.client.ListBrokenProjects(s.ctx, &pb.ListBrokenProjectsRequest{Queue: brokenProjectsQueue, PageSize: 2})
	require.NoError(t, err)
	require.Len(t, first.GetProjects(), 2)
	require.True(t, proto.Equal(&pb.ProjectSummary{Project: "c", Degree: 0.5, RequestId: int64(10), ChangedAtMs: 2000, FirstBrokenRequestId: int64(9), BrokenSinceMs: 1000}, first.GetProjects()[0]))
	require.Equal(t, "d", first.GetProjects()[1].GetProject())
	require.NotEmpty(t, first.GetNextPageToken())
	_, err = s.client.ListBrokenProjects(s.ctx, &pb.ListBrokenProjectsRequest{Queue: listOtherQueue, PageToken: first.GetNextPageToken()})
	require.Equal(t, codes.InvalidArgument, status.Code(err))
	second, err := s.client.ListBrokenProjects(s.ctx, &pb.ListBrokenProjectsRequest{Queue: brokenProjectsQueue, PageSize: 1, PageToken: first.GetNextPageToken()})
	require.NoError(t, err)
	require.Len(t, second.GetProjects(), 1)
	require.Equal(t, "e", second.GetProjects()[0].GetProject())
	require.Empty(t, second.GetNextPageToken())

	recovered, err := stores.GetProjectSummaryStore().Get(s.ctx, "d")
	require.NoError(t, err)
	recovered.Degree = 0
	recovered.FirstBrokenRequestID = int64(0)
	recovered.BrokenSinceMs = 0
	recovered.RequestID = int64(11)
	recovered.ChangedAtMs = 3000
	require.NoError(t, stores.GetProjectSummaryStore().Update(s.ctx, recovered, 2, 3))
	current, err := s.client.ListBrokenProjects(s.ctx, &pb.ListBrokenProjectsRequest{Queue: brokenProjectsQueue})
	require.NoError(t, err)
	require.Len(t, current.GetProjects(), 2)
	require.Equal(t, "c", current.GetProjects()[0].GetProject())
	require.Equal(t, "e", current.GetProjects()[1].GetProject())
	require.Empty(t, current.GetNextPageToken())
}
