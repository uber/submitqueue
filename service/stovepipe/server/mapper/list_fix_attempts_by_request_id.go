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

// ProtoToListFixAttemptsByRequestIDRequest maps request scope and pagination.
func ProtoToListFixAttemptsByRequestIDRequest(req *pb.ListFixAttemptsByRequestIDRequest) entity.ListFixAttemptsByRequestIDRequest {
	return entity.ListFixAttemptsByRequestIDRequest{Queue: req.GetQueue(), RequestID: req.GetRequestId(), PageSize: req.GetPageSize(), PageToken: req.GetPageToken()}
}

// ListFixAttemptsByRequestIDResultToProto exposes only recorded milestones and the verified link.
func ListFixAttemptsByRequestIDResultToProto(result entity.ListFixAttemptsByRequestIDResult) *pb.ListFixAttemptsByRequestIDResponse {
	response := &pb.ListFixAttemptsByRequestIDResponse{NextPageToken: result.NextPageToken}
	for _, summary := range result.FixAttempts {
		attempt := &pb.FixAttempt{ExecutorId: summary.ExecutorID, FixId: summary.FixID}
		if summary.SubmittedAtMs > 0 {
			attempt.Submission = &pb.FixAttempt_SubmittedAtMs{SubmittedAtMs: summary.SubmittedAtMs}
		}
		if summary.DispatchedAtMs > 0 {
			attempt.ReportRecording = &pb.FixAttempt_ReportRecordedAtMs{ReportRecordedAtMs: summary.DispatchedAtMs}
		}
		if summary.AvailableAtMs > 0 {
			attempt.Availability = &pb.FixAttempt_AvailableAtMs{AvailableAtMs: summary.AvailableAtMs}
			attempt.ChangeUrl = summary.ChangeURL
		}
		response.FixAttempts = append(response.FixAttempts, attempt)
	}
	return response
}
