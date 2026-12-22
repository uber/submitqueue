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

package handler

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	pb "github.com/uber/submitqueue/api/stovepipe/protopb"
	"github.com/uber/submitqueue/stovepipe/controller"
	controllermock "github.com/uber/submitqueue/stovepipe/controller/mock"
	"github.com/uber/submitqueue/stovepipe/entity"
	"github.com/uber/submitqueue/stovepipe/extension/storage"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestListFixAttemptsByRequestID(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		code codes.Code
	}{
		{name: "partial milestones"},
		{name: "invalid request", err: controller.ErrInvalidRequest, code: codes.InvalidArgument},
		{name: "unknown request", err: storage.ErrNotFound, code: codes.NotFound},
		{name: "cancelled", err: context.Canceled, code: codes.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reader := controllermock.NewMockListFixAttemptsByRequestIDController(gomock.NewController(t))
			reader.EXPECT().ListFixAttemptsByRequestID(gomock.Any(), entity.ListFixAttemptsByRequestIDRequest{
				Queue: "main", RequestID: int64(12), PageSize: 10, PageToken: "opaque",
			}).Return(entity.ListFixAttemptsByRequestIDResult{NextPageToken: "next", FixAttempts: []entity.FixSummary{
				{ExecutorID: "repair", FixID: "run/1", SubmittedAtMs: 12, DispatchedAtMs: 13},
				{ExecutorID: "repair", FixID: "run/2", AvailableAtMs: 14, ChangeURL: "https://example.test/pull/1"},
			}}, tc.err)
			server := &StovepipeServer{fixAttemptsController: reader}
			response, err := server.ListFixAttemptsByRequestID(context.Background(), &pb.ListFixAttemptsByRequestIDRequest{
				Queue: "main", RequestId: int64(12), PageSize: 10, PageToken: "opaque",
			})
			require.Equal(t, tc.code, status.Code(err))
			if tc.code == codes.OK {
				require.Equal(t, "next", response.GetNextPageToken())
				require.Equal(t, []*pb.FixAttempt{
					{ExecutorId: "repair", FixId: "run/1", Submission: &pb.FixAttempt_SubmittedAtMs{SubmittedAtMs: 12}, ReportRecording: &pb.FixAttempt_ReportRecordedAtMs{ReportRecordedAtMs: 13}},
					{ExecutorId: "repair", FixId: "run/2", Availability: &pb.FixAttempt_AvailableAtMs{AvailableAtMs: 14}, ChangeUrl: "https://example.test/pull/1"},
				}, response.GetFixAttempts())
			}
		})
	}
}
