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
	pb "github.com/uber/submitqueue/api/stovepipe/protopb"
	"github.com/uber/submitqueue/stovepipe/entity"
)

func ProtoToListProjectHistoryRequest(req *pb.ListProjectHistoryRequest) entity.ListProjectHistoryRequest {
	return entity.ListProjectHistoryRequest{
		Queue: req.GetQueue(), Project: req.GetProject(), PageSize: req.GetPageSize(), PageToken: req.GetPageToken(),
		AcceptedAtOrAfterMs: req.GetAcceptedAtOrAfterMs(), HasAcceptedAtOrAfterMs: req.GetAcceptedLowerBound() != nil,
		AcceptedBeforeMs: req.GetAcceptedBeforeMs(), HasAcceptedBeforeMs: req.GetAcceptedUpperBound() != nil,
	}
}

func ListProjectHistoryResultToProto(result entity.ListProjectHistoryResult) *pb.ListProjectHistoryResponse {
	entries := make([]*pb.ProjectHistoryEntry, len(result.Entries))
	for i, entry := range result.Entries {
		entries[i] = &pb.ProjectHistoryEntry{
			Project: entry.Project, RequestId: entry.RequestID, Degree: entry.Degree, TimestampMs: entry.TimestampMs,
			StateSource: string(entry.StateSource), FirstBrokenRequestId: entry.FirstBrokenRequestID, BrokenSinceMs: entry.BrokenSinceMs,
		}
	}
	return &pb.ListProjectHistoryResponse{Entries: entries, NextPageToken: result.NextPageToken,
		AcceptedAtOrAfterMs: result.AcceptedAtOrAfterMs, AcceptedBeforeMs: result.AcceptedBeforeMs}
}
