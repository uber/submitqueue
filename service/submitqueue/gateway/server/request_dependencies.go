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

	pb "github.com/uber/submitqueue/api/submitqueue/gateway/protopb"
	"github.com/uber/submitqueue/submitqueue/entity"
	"github.com/uber/submitqueue/submitqueue/gateway/controller"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// GetRequestDependencies maps the optional read without changing primary reads.
func (s *GatewayServer) GetRequestDependencies(ctx context.Context, req *pb.GetRequestDependenciesRequest) (*pb.GetRequestDependenciesResponse, error) {
	result, err := s.requestDependenciesController.GetRequestDependencies(ctx, entity.GetRequestSummaryByIDRequest{
		ID: req.GetSqid(), Queue: req.GetQueue(),
	})
	switch {
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return nil, status.FromContextError(err).Err()
	case controller.IsRequestNotFound(err), controller.IsInvalidRequest(err), controller.IsUnrecognizedQueue(err), controller.IsInternalConsistency(err):
		return nil, gatewayStatusError(err)
	case err != nil:
		return nil, status.Error(codes.Unavailable, "request dependency observation unavailable")
	}
	dependencies := make([]*pb.RequestDependency, 0, len(result.Dependencies))
	for _, dependency := range result.Dependencies {
		dependencies = append(dependencies, &pb.RequestDependency{
			Sqid: dependency.RequestID, BatchId: dependency.BatchID, BatchState: string(dependency.BatchState),
		})
	}
	return &pb.GetRequestDependenciesResponse{
		Queue: result.Queue, Sqid: result.RequestID, BatchId: result.BatchID,
		State: string(result.State), ObservedAtMs: result.ObservedAtMs, PathId: result.PathID, Dependencies: dependencies,
	}, nil
}
