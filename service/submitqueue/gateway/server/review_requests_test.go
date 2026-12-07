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
	"net"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/uber-go/tally"
	pb "github.com/uber/submitqueue/api/submitqueue/gateway/protopb"
	"github.com/uber/submitqueue/platform/base/change"
	"github.com/uber/submitqueue/platform/base/change/reviewuri"
	"github.com/uber/submitqueue/submitqueue/entity"
	qcmock "github.com/uber/submitqueue/submitqueue/extension/queueconfig/mock"
	storagemock "github.com/uber/submitqueue/submitqueue/extension/storage/mock"
	"github.com/uber/submitqueue/submitqueue/gateway/controller"
	storage "github.com/uber/submitqueue/submitqueue/gateway/extension/storage"
	gwmock "github.com/uber/submitqueue/submitqueue/gateway/extension/storage/mock"
	"go.uber.org/mock/gomock"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

func TestListReviewRequestsGRPC(t *testing.T) {
	ctrl := gomock.NewController(t)
	configs := qcmock.NewMockStore(ctrl)
	factory := gwmock.NewMockFactory(ctrl)
	stores := gwmock.NewMockStorage(ctrl)
	changes := storagemock.NewMockReviewRequestStore(ctrl)
	summaries := storagemock.NewMockRequestSummaryStore(ctrl)
	logical := "phab://review.example.com/D1"
	summary := entity.RequestSummary{Queue: "q", RequestID: "7", ReceivedAtMs: 100, Status: entity.RequestStatusLanded, ChangeURIs: []string{logical + "/2"}}
	configs.EXPECT().Get(gomock.Any(), "q").Return(entity.QueueConfig{}, nil)
	factory.EXPECT().For(storage.Config{QueueName: "q"}).Return(stores, nil)
	stores.EXPECT().GetReviewRequestStore().Return(changes)
	stores.EXPECT().GetRequestSummaryStore().Return(summaries)
	changes.EXPECT().List(gomock.Any(), gomock.Any()).Return([]entity.ReviewRequest{{Queue: "q", ReviewURI: change.ReviewURI(logical), ChangeURI: logical + "/2", ReceivedAtMs: 100, RequestID: "7"}}, nil)
	summaries.EXPECT().Get(gomock.Any(), "7").Return(summary, nil)
	listener := bufconn.Listen(1024 * 1024)
	server := grpc.NewServer(grpc.UnaryInterceptor(func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
		response, err := next(ctx, req)
		return response, gatewayStatusError(err)
	}))
	pb.RegisterSubmitQueueGatewayServer(server, &GatewayServer{reviewRequestsController: controller.NewReviewRequestsController(zap.NewNop().Sugar(), tally.NoopScope, factory, configs, reviewuri.Builtins())})
	served := make(chan error, 1)
	go func() { served <- server.Serve(listener) }()
	t.Cleanup(func() { server.Stop(); listener.Close(); <-served })
	conn, err := grpc.NewClient("passthrough:///local-gateway", grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return listener.Dial() }), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close() })
	client := pb.NewSubmitQueueGatewayClient(conn)
	response, err := client.ListReviewRequests(context.Background(), &pb.ListReviewRequestsRequest{Queue: "q", ReviewUri: logical, ChangeUri: logical + "/2", PageSize: 10})
	require.NoError(t, err)
	require.Len(t, response.GetRequests(), 1)
	assert.Equal(t, "7", response.GetRequests()[0].GetSqid())
	assert.True(t, response.GetIndexedOnly())
	assert.Empty(t, response.GetNextPageToken())
	_, err = client.ListReviewRequests(context.Background(), &pb.ListReviewRequestsRequest{Queue: "q", ReviewUri: logical, ChangeUri: strings.Repeat("a", 40)})
	assert.Equal(t, codes.InvalidArgument, status.Code(err))
}
