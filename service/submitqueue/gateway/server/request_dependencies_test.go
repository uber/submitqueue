// Copyright (c) 2026 Uber Technologies, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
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
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/uber-go/tally"
	pb "github.com/uber/submitqueue/api/submitqueue/gateway/protopb"
	shared "github.com/uber/submitqueue/submitqueue/core/dependencyobservation"
	"github.com/uber/submitqueue/submitqueue/entity"
	storemock "github.com/uber/submitqueue/submitqueue/extension/storage/mock"
	"github.com/uber/submitqueue/submitqueue/gateway/controller"
	controllermock "github.com/uber/submitqueue/submitqueue/gateway/controller/mock"
	gwstorage "github.com/uber/submitqueue/submitqueue/gateway/extension/storage"
	gwmock "github.com/uber/submitqueue/submitqueue/gateway/extension/storage/mock"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestRequestDependenciesRPCUsesOnlyGatewayEvidence(t *testing.T) {
	for _, scenario := range []string{"waiting", "hidden member", "projection failure", "cancelled parent read"} {
		t.Run(scenario, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			summaries := controllermock.NewMockRequestSummaryController(ctrl)
			factory := gwmock.NewMockFactory(ctrl)
			aggregate := gwmock.NewMockStorage(ctrl)
			store := storemock.NewMockBatchDependencyProjectionStore(ctrl)
			parent := entity.RequestSummary{Queue: "q", RequestID: "8000", Version: 5, Status: entity.RequestStatusSpeculating, Metadata: map[string]string{"batch_id": "100", shared.AdmissionVersionMetadata: "4"}}
			expectedCode := codes.OK
			if scenario == "cancelled parent read" {
				summaries.EXPECT().GetRequestSummaryByID(gomock.Any(), gomock.Any()).Return(entity.RequestSummary{}, context.Canceled)
				expectedCode = codes.Canceled
			} else {
				parentReads := 1
				if scenario == "waiting" {
					parentReads = 2
				}
				summaries.EXPECT().GetRequestSummaryByID(gomock.Any(), entity.GetRequestSummaryByIDRequest{Queue: "q", ID: "8000"}).Return(parent, nil).Times(parentReads)
				factory.EXPECT().For(gwstorage.Config{QueueName: "q"}).Return(aggregate, nil)
				aggregate.EXPECT().GetBatchDependencyProjectionStore().Return(store)
				projection := entity.BatchDependencyProjection{Coherent: true, Version: 1, Observation: entity.BatchDependencies{Queue: "q", BatchID: "100", HeadState: entity.BatchStateSpeculating, HeadVersion: 4, PathSetVersion: 7, DependencyVersions: []entity.BatchDependencyVersion{{BatchID: "99", Version: 2}}, State: entity.DependencyObservationWaiting, PathID: "passed-path", ObservedAtMs: time.Now().UnixMilli(), Dependencies: []entity.RequestDependency{{RequestID: "9000", BatchID: "99", BatchState: entity.BatchStateLanding}}}}
				var err error
				if scenario == "projection failure" {
					err = errors.New("private backend details request9000 path=passed-path")
					expectedCode = codes.Unavailable
				}
				store.EXPECT().Get(gomock.Any(), "100").Return(projection, err)
				if scenario != "projection failure" {
					member := entity.RequestSummary{Queue: "q", RequestID: "9000", Version: 3, Status: entity.RequestStatusLanding, Metadata: map[string]string{"batch_id": "99"}}
					var hidden error
					if scenario == "hidden member" {
						hidden = status.Error(codes.PermissionDenied, "private member9000")
					}
					summaries.EXPECT().GetRequestSummaryByID(gomock.Any(), entity.GetRequestSummaryByIDRequest{Queue: "q", ID: "9000"}).Return(member, hidden)
				}
			}
			gateway := &GatewayServer{requestDependenciesController: controller.NewRequestDependenciesController(summaries, factory, tally.NoopScope)}
			client := queueStatusTestClient(t, gateway)
			response, err := client.GetRequestDependencies(t.Context(), &pb.GetRequestDependenciesRequest{Queue: "q", Sqid: "8000"})
			assert.Equal(t, expectedCode, status.Code(err))
			if expectedCode != codes.OK {
				assert.Nil(t, response)
				if expectedCode == codes.Unavailable {
					assert.Equal(t, status.Error(codes.Unavailable, "request dependency observation unavailable"), err)
				}
				return
			}
			require.NoError(t, err)
			if scenario == "waiting" {
				assert.Equal(t, "waiting", response.GetState())
				require.Len(t, response.GetDependencies(), 1)
				assert.Equal(t, "9000", response.GetDependencies()[0].GetSqid())
			} else {
				assert.Equal(t, "unavailable", response.GetState())
				assert.Empty(t, response.GetDependencies())
				assert.Empty(t, response.GetPathId())
				assert.Empty(t, response.GetBatchId())
				assert.Zero(t, response.GetObservedAtMs())
			}
		})
	}
}

func TestRequestDependenciesOldGatewayIsUnsupported(t *testing.T) {
	client := queueStatusTestClient(t, &pb.UnimplementedSubmitQueueGatewayServer{})
	response, err := client.GetRequestDependencies(t.Context(), &pb.GetRequestDependenciesRequest{Queue: "q", Sqid: "8000"})
	assert.Nil(t, response)
	assert.Equal(t, codes.Unimplemented, status.Code(err))
}
