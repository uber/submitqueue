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

package main

import (
	"context"
	"errors"
	"net"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/uber-go/tally"
	pb "github.com/uber/submitqueue/api/submitqueue/gateway/protopb"
	"github.com/uber/submitqueue/submitqueue/entity"
	"github.com/uber/submitqueue/submitqueue/extension/queueconfig"
	qcmock "github.com/uber/submitqueue/submitqueue/extension/queueconfig/mock"
	qpmock "github.com/uber/submitqueue/submitqueue/extension/queuepause/mock"
	"github.com/uber/submitqueue/submitqueue/gateway/controller"
	"go.uber.org/mock/gomock"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

func TestGetQueueStatusRPC(t *testing.T) {
	tests := []struct {
		name      string
		queue     string
		pause     entity.QueuePause
		configErr error
		pauseErr  error
		wantCode  codes.Code
	}{
		{name: "hold with multiline message", queue: "main", pause: entity.QueuePause{FreezeProcessing: true, Reason: "**Maintenance**\n\nPlease wait for [updates](https://status.example/)."}},
		{name: "drain", queue: "main", pause: entity.QueuePause{RejectLands: true}},
		{name: "running with stored message", queue: "main", pause: entity.QueuePause{Reason: "Previous maintenance"}},
		{name: "empty queue", wantCode: codes.InvalidArgument},
		{name: "unknown queue", queue: "missing", configErr: queueconfig.ErrNotFound, wantCode: codes.InvalidArgument},
		{name: "configuration unavailable", queue: "main", configErr: errors.New("private configuration details"), wantCode: codes.Unavailable},
		{name: "pause unavailable", queue: "main", pauseErr: errors.New("private backend details"), wantCode: codes.Unavailable},
		{name: "access denied", queue: "main", configErr: status.Error(codes.PermissionDenied, "private access details"), wantCode: codes.PermissionDenied},
		{name: "unauthenticated", queue: "main", configErr: status.Error(codes.Unauthenticated, "private credential details"), wantCode: codes.Unauthenticated},
		{name: "read cancelled", queue: "main", pauseErr: context.Canceled, wantCode: codes.Canceled},
		{name: "read expired", queue: "main", pauseErr: context.DeadlineExceeded, wantCode: codes.DeadlineExceeded},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			queueConfigs := qcmock.NewMockStore(ctrl)
			queuePauses := qpmock.NewMockStore(ctrl)
			if tt.queue != "" {
				queueConfigs.EXPECT().Get(gomock.Any(), tt.queue).Return(entity.QueueConfig{Name: tt.queue}, tt.configErr)
				if tt.configErr == nil {
					queuePauses.EXPECT().Get(gomock.Any(), tt.queue).Return(tt.pause, tt.pauseErr)
				}
			}
			gateway := &GatewayServer{
				queueStatusController: controller.NewQueueStatusController(zap.NewNop().Sugar(), tally.NoopScope, queueConfigs, queuePauses),
			}
			client := queueStatusTestClient(t, gateway)
			got, err := client.GetQueueStatus(context.Background(), &pb.GetQueueStatusRequest{Queue: tt.queue})
			require.Equal(t, tt.wantCode, status.Code(err))
			if tt.wantCode != codes.OK {
				assert.Nil(t, got)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.queue, got.GetQueue())
			assert.Equal(t, tt.pause.RejectLands, got.GetRejectLands())
			assert.Equal(t, tt.pause.FreezeProcessing, got.GetFreezeProcessing())
			assert.Equal(t, tt.pause.Reason, got.GetReason())
			assert.Positive(t, got.GetObservedAtMs())
		})
	}
}

func TestGetQueueStatusUnsupportedServer(t *testing.T) {
	client := queueStatusTestClient(t, &pb.UnimplementedSubmitQueueGatewayServer{})
	got, err := client.GetQueueStatus(context.Background(), &pb.GetQueueStatusRequest{Queue: "main"})
	assert.Nil(t, got)
	assert.Equal(t, codes.Unimplemented, status.Code(err))
}

func queueStatusTestClient(t *testing.T, gateway pb.SubmitQueueGatewayServer) pb.SubmitQueueGatewayClient {
	t.Helper()
	listener := bufconn.Listen(1024 * 1024)
	server := grpc.NewServer(grpc.UnaryInterceptor(
		func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
			result, err := handler(ctx, req)
			if err != nil {
				return nil, gatewayStatusError(err)
			}
			return result, nil
		},
	))
	pb.RegisterSubmitQueueGatewayServer(server, gateway)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	t.Cleanup(func() { _ = listener.Close() })
	conn, err := grpc.NewClient("passthrough:///queue-status", grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithContextDialer(
		func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) },
	))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	return pb.NewSubmitQueueGatewayClient(conn)
}
