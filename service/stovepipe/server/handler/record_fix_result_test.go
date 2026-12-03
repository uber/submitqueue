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
	"encoding/json"
	"net"
	"testing"

	"github.com/stretchr/testify/require"
	pb "github.com/uber/submitqueue/api/stovepipe/protopb"
	"github.com/uber/submitqueue/stovepipe/controller"
	controllermock "github.com/uber/submitqueue/stovepipe/controller/mock"
	"github.com/uber/submitqueue/stovepipe/entity"
	"github.com/uber/submitqueue/stovepipe/extension/storage"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

func TestRecordFixResult(t *testing.T) {
	for _, tt := range []struct {
		name string
		err  error
		code codes.Code
	}{
		{name: "durable result", code: codes.OK},
		{name: "invalid", err: controller.ErrInvalidRequest, code: codes.InvalidArgument},
		{name: "conflict", err: storage.ErrAlreadyExists, code: codes.AlreadyExists},
	} {
		t.Run(tt.name, func(t *testing.T) {
			c := controllermock.NewMockRecordFixResultController(gomock.NewController(t))
			c.EXPECT().RecordFixResult(gomock.Any(), entity.FixResult{Queue: "main", ExecutorID: "repair", FixID: "42", ResultJSON: json.RawMessage(`{}`)}).Return(tt.err)
			s := &StovepipeServer{fixResultController: c}
			resp, err := s.RecordFixResult(peer.NewContext(t.Context(), &peer.Peer{Addr: &net.TCPAddr{IP: net.ParseIP("127.0.0.1")}}), &pb.RecordFixResultRequest{Queue: "main", ExecutorId: "repair", FixId: "42", ResultJson: `{}`})
			require.Equal(t, tt.code, status.Code(err))
			if tt.err == nil {
				require.NotNil(t, resp)
			}
		})
	}
}

func TestRecordFixResultDeniesRemotePeer(t *testing.T) {
	s := &StovepipeServer{}
	ctx := peer.NewContext(t.Context(), &peer.Peer{Addr: &net.TCPAddr{IP: net.ParseIP("192.0.2.10")}})
	_, err := s.RecordFixResult(ctx, &pb.RecordFixResultRequest{})
	require.Equal(t, codes.PermissionDenied, status.Code(err))
}
