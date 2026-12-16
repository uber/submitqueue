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
	"errors"

	"github.com/stretchr/testify/require"
	pb "github.com/uber/submitqueue/api/stovepipe/protopb"
	"github.com/uber/submitqueue/stovepipe/entity"
	"github.com/uber/submitqueue/stovepipe/extension/storage"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

const (
	projectHistoryQueue      = "e2e-stovepipe/project-history"
	projectHistoryOtherQueue = "e2e-stovepipe/project-history-other"
)

func (s *StovepipeE2ESuite) TestListProjectHistory() {
	t := s.T()
	store, err := s.appStorage.For(projectHistoryQueue)
	require.NoError(t, err)
	logs := store.GetProjectLogStore()
	acceptedAtByRequest := make(map[int64]int64)
	for _, acceptance := range []entity.RequestAcceptance{
		{Queue: projectHistoryQueue, RequestID: int64(101), AcceptedAtMs: 350},
		{Queue: projectHistoryQueue, RequestID: int64(100), AcceptedAtMs: 300},
		{Queue: projectHistoryQueue, RequestID: int64(10), AcceptedAtMs: 200},
		{Queue: projectHistoryQueue, RequestID: int64(9), AcceptedAtMs: 100},
		{Queue: projectHistoryQueue, RequestID: int64(8), AcceptedAtMs: 50},
	} {
		require.NoError(t, store.GetRequestAcceptanceStore().Create(s.ctx, acceptance))
		acceptedAtByRequest[acceptance.RequestID] = acceptance.AcceptedAtMs
	}
	for _, entry := range []entity.ProjectLog{
		{Project: "service", RequestID: int64(9), Degree: 0.5, TimestampMs: 1000, StateSource: entity.ProjectStateSourceFact, FirstBrokenRequestID: int64(9), BrokenSinceMs: 1000},
		{Project: "service", RequestID: int64(100), TimestampMs: 500, StateSource: entity.ProjectStateSourceBaselineUnchanged, FirstBrokenRequestID: int64(9), BrokenSinceMs: 1000},
		{Project: "service", RequestID: int64(8), TimestampMs: 100, StateSource: entity.ProjectStateSourceFact},
		{Project: "service", RequestID: int64(10), Degree: 0.5, TimestampMs: 2000, StateSource: entity.ProjectStateSourceFact, FirstBrokenRequestID: int64(9), BrokenSinceMs: 1000},
		{Project: "Service", RequestID: int64(100), TimestampMs: 100, StateSource: entity.ProjectStateSourceFact},
		{Project: "service", RequestID: int64(777), TimestampMs: 100, StateSource: entity.ProjectStateSourceFact},
	} {
		require.NoError(t, logs.Create(s.ctx, entry))
		if acceptedAtMs := acceptedAtByRequest[entry.RequestID]; acceptedAtMs > 0 {
			s.seedProjectHistoryEntries(projectHistoryQueue, entry.Project, entry.RequestID, acceptedAtMs)
		}
	}
	other, err := s.appStorage.For(projectHistoryOtherQueue)
	require.NoError(t, err)
	require.NoError(t, other.GetProjectLogStore().Create(s.ctx, entity.ProjectLog{Project: "service", RequestID: int64(99), TimestampMs: 100, StateSource: entity.ProjectStateSourceFact}))
	require.NoError(t, other.GetRequestAcceptanceStore().Create(s.ctx, entity.RequestAcceptance{Queue: projectHistoryOtherQueue, RequestID: int64(99), AcceptedAtMs: 150}))
	s.seedProjectHistoryEntries(projectHistoryOtherQueue, "service", 99, 150)

	first, err := s.client.ListProjectHistory(s.ctx, &pb.ListProjectHistoryRequest{
		Queue: projectHistoryQueue, Project: "service", PageSize: 2,
		AcceptedLowerBound: &pb.ListProjectHistoryRequest_AcceptedAtOrAfterMs{AcceptedAtOrAfterMs: 100},
		AcceptedUpperBound: &pb.ListProjectHistoryRequest_AcceptedBeforeMs{AcceptedBeforeMs: 400},
	})
	require.NoError(t, err)
	require.Len(t, first.GetEntries(), 2)
	require.True(t, proto.Equal(&pb.ProjectHistoryEntry{Project: "service", RequestId: int64(100), TimestampMs: 500, StateSource: "baseline_unchanged", FirstBrokenRequestId: int64(9), BrokenSinceMs: 1000}, first.GetEntries()[0]))
	require.Equal(t, int64(10), first.GetEntries()[1].GetRequestId())
	require.Equal(t, 0.5, first.GetEntries()[1].GetDegree())
	require.EqualValues(t, 100, first.GetAcceptedAtOrAfterMs())
	require.EqualValues(t, 400, first.GetAcceptedBeforeMs())
	require.NotEmpty(t, first.GetNextPageToken())
	for _, request := range []*pb.ListProjectHistoryRequest{
		{Queue: projectHistoryOtherQueue, Project: "service", PageToken: first.GetNextPageToken()},
		{Queue: projectHistoryQueue, Project: "other", PageToken: first.GetNextPageToken()},
		{Queue: projectHistoryQueue, PageToken: first.GetNextPageToken()},
		{Queue: projectHistoryQueue, Project: "service", PageSize: 201},
		{Queue: projectHistoryQueue, Project: "service", PageToken: first.GetNextPageToken(), AcceptedUpperBound: &pb.ListProjectHistoryRequest_AcceptedBeforeMs{AcceptedBeforeMs: 401}},
	} {
		_, err := s.client.ListProjectHistory(s.ctx, request)
		require.Equal(t, codes.InvalidArgument, status.Code(err))
	}
	require.NoError(t, logs.Create(s.ctx, entity.ProjectLog{Project: "service", RequestID: int64(200), TimestampMs: 3000, StateSource: entity.ProjectStateSourceRepositoryGreen}))
	require.NoError(t, store.GetRequestAcceptanceStore().Create(s.ctx, entity.RequestAcceptance{Queue: projectHistoryQueue, RequestID: int64(200), AcceptedAtMs: 500}))
	s.seedProjectHistoryEntries(projectHistoryQueue, "service", 200, 500)
	last, err := s.client.ListProjectHistory(s.ctx, &pb.ListProjectHistoryRequest{Queue: projectHistoryQueue, Project: "service", PageSize: 1, PageToken: first.GetNextPageToken()})
	require.NoError(t, err)
	require.Len(t, last.GetEntries(), 1)
	require.Equal(t, int64(9), last.GetEntries()[0].GetRequestId())
	require.Equal(t, 0.5, last.GetEntries()[0].GetDegree())
	require.EqualValues(t, 400, last.GetAcceptedBeforeMs())
	require.Empty(t, last.GetNextPageToken())

	all, err := s.client.ListProjectHistory(s.ctx, &pb.ListProjectHistoryRequest{Queue: projectHistoryQueue, PageSize: 1, AcceptedUpperBound: &pb.ListProjectHistoryRequest_AcceptedBeforeMs{AcceptedBeforeMs: 400}})
	require.NoError(t, err)
	require.Len(t, all.GetEntries(), 1)
	require.Equal(t, "Service", all.GetEntries()[0].GetProject())
	require.NotEmpty(t, all.GetNextPageToken())
	resumed, err := s.client.ListProjectHistory(s.ctx, &pb.ListProjectHistoryRequest{Queue: projectHistoryQueue, PageSize: 1, PageToken: all.GetNextPageToken()})
	require.NoError(t, err)
	require.Len(t, resumed.GetEntries(), 1)
	require.Equal(t, int64(100), resumed.GetEntries()[0].GetRequestId())
	require.Equal(t, "service", resumed.GetEntries()[0].GetProject())
	require.NotEmpty(t, resumed.GetNextPageToken())
	rest, err := s.client.ListProjectHistory(s.ctx, &pb.ListProjectHistoryRequest{Queue: projectHistoryQueue, PageToken: resumed.GetNextPageToken()})
	require.NoError(t, err)
	require.Len(t, rest.GetEntries(), 3)
	for i, requestID := range []int64{10, 9, 8} {
		require.Equal(t, requestID, rest.GetEntries()[i].GetRequestId())
	}
	require.Empty(t, rest.GetNextPageToken())

	for i := range 201 {
		requestID := int64(1000 + i)
		require.NoError(t, store.GetRequestAcceptanceStore().Create(s.ctx, entity.RequestAcceptance{Queue: projectHistoryQueue, RequestID: requestID, AcceptedAtMs: int64(1000 + i)}))
	}
	require.NoError(t, store.GetRequestAcceptanceStore().Create(s.ctx, entity.RequestAcceptance{Queue: projectHistoryQueue, RequestID: int64(750), AcceptedAtMs: 900}))
	require.NoError(t, logs.Create(s.ctx, entity.ProjectLog{Project: "rare", RequestID: int64(750), TimestampMs: 9000, StateSource: entity.ProjectStateSourceFact}))
	s.seedProjectHistoryEntries(projectHistoryQueue, "rare", 750, 900)
	found, err := s.client.ListProjectHistory(s.ctx, &pb.ListProjectHistoryRequest{Queue: projectHistoryQueue, Project: "rare", AcceptedUpperBound: &pb.ListProjectHistoryRequest_AcceptedBeforeMs{AcceptedBeforeMs: 2000}})
	require.NoError(t, err)
	require.Len(t, found.GetEntries(), 1)
	require.Equal(t, int64(750), found.GetEntries()[0].GetRequestId())
	require.EqualValues(t, 9000, found.GetEntries()[0].GetTimestampMs())
	require.Empty(t, found.GetNextPageToken())
}

func (s *StovepipeE2ESuite) seedProjectHistoryEntries(queue, project string, requestID, acceptedAtMs int64) {
	s.T().Helper()
	store, err := s.appStorage.For(queue)
	require.NoError(s.T(), err)
	entry := entity.ProjectLogByAcceptance{Project: project, AcceptedAtMs: acceptedAtMs, RequestID: requestID}
	require.NoError(s.T(), store.GetProjectLogByAcceptanceStore().Create(s.ctx, entry))
	entry.Project = ""
	if err := store.GetProjectLogByAcceptanceStore().Create(s.ctx, entry); !errors.Is(err, storage.ErrAlreadyExists) {
		require.NoError(s.T(), err)
	}
}
