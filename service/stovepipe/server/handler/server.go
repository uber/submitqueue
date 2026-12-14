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

// Package handler implements Stovepipe's gRPC service handlers.
package handler

import (
	"context"
	"errors"
	"net"

	"github.com/uber/submitqueue/stovepipe/core/queuelog"
	"github.com/uber/submitqueue/stovepipe/core/queuestate"
	"github.com/uber/submitqueue/stovepipe/extension/sourcecontrol"
	"github.com/uber/submitqueue/stovepipe/extension/storage"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"

	pb "github.com/uber/submitqueue/api/stovepipe/protopb"
	"github.com/uber/submitqueue/service/stovepipe/server/mapper"
	"github.com/uber/submitqueue/stovepipe/controller"
)

// StovepipeServer wraps the controllers and implements the gRPC service interface.
type StovepipeServer struct {
	pb.UnimplementedStovepipeServer
	pingController           *controller.PingController
	ingestController         *controller.IngestController
	requestHistoryController controller.RequestHistoryController
	projectStatusController  controller.ProjectStatusController
	nearestGreenController   controller.NearestGreenChangeController
	listController           controller.ListController
	openIssuesController     controller.ListOpenIssuesController
	projectsController       controller.ListProjectsController
	brokenProjectsController controller.ListBrokenProjectsController
	projectHistoryController controller.ListProjectHistoryController
	requestIssuesController  controller.GetIssuesByRequestIDController
	projectIssuesController  controller.ProjectIssuesController
	queueStatusController    controller.GetQueueStatusController
	issueHistoryController   controller.ListIssueHistoryController
	fixReportController      controller.RecordFixReportController
	fixAttemptsController    controller.ListFixAttemptsByRequestIDController
}

// NewStovepipeServer creates a gRPC service handler from Stovepipe controllers.
func NewStovepipeServer(
	pingController *controller.PingController,
	ingestController *controller.IngestController,
	requestHistoryController controller.RequestHistoryController,
	projectStatusController controller.ProjectStatusController,
	listController controller.ListController,
	queueStatusController controller.GetQueueStatusController,
	openIssuesController controller.ListOpenIssuesController,
	requestIssuesController controller.GetIssuesByRequestIDController,
	projectIssuesController controller.ProjectIssuesController,
	issueHistoryController controller.ListIssueHistoryController,
	fixReportController controller.RecordFixReportController,
	projectsController controller.ListProjectsController,
	brokenProjectsController controller.ListBrokenProjectsController,
	projectHistoryController controller.ListProjectHistoryController,
	fixAttemptsController controller.ListFixAttemptsByRequestIDController,
	nearestGreenController controller.NearestGreenChangeController,
) *StovepipeServer {
	return &StovepipeServer{
		pingController:           pingController,
		ingestController:         ingestController,
		requestHistoryController: requestHistoryController,
		projectStatusController:  projectStatusController,
		nearestGreenController:   nearestGreenController,
		listController:           listController,
		openIssuesController:     openIssuesController,
		projectsController:       projectsController,
		brokenProjectsController: brokenProjectsController,
		projectHistoryController: projectHistoryController,
		requestIssuesController:  requestIssuesController,
		projectIssuesController:  projectIssuesController,
		queueStatusController:    queueStatusController,
		issueHistoryController:   issueHistoryController,
		fixReportController:      fixReportController,
		fixAttemptsController:    fixAttemptsController,
	}
}

// Ping delegates to the controller.
func (s *StovepipeServer) Ping(ctx context.Context, req *pb.PingRequest) (*pb.PingResponse, error) {
	return s.pingController.Ping(ctx, req)
}

// Ingest maps the wire request to an entity, delegates to the controller, and maps
// the result back to the wire response.
func (s *StovepipeServer) Ingest(ctx context.Context, req *pb.IngestRequest) (*pb.IngestResponse, error) {
	result, err := s.ingestController.Ingest(ctx, mapper.ProtoToIngestRequest(req))
	if err != nil {
		switch {
		case errors.Is(err, queuestate.ErrInvalidChange), controller.IsInvalidRequest(err):
			return nil, status.Error(codes.InvalidArgument, err.Error())
		}
		return nil, err
	}
	return mapper.IngestResultToProto(result), nil
}

func (s *StovepipeServer) RecordFixReport(ctx context.Context, req *pb.RecordFixReportRequest) (*pb.RecordFixReportResponse, error) {
	// The reference host has no workload authorizer. Never trust forwarded caller headers here.
	remote, ok := peer.FromContext(ctx)
	if !ok || remote.Addr == nil {
		return nil, status.Error(codes.PermissionDenied, "local executor connection required")
	}
	addr, ok := remote.Addr.(*net.TCPAddr)
	if !ok || !addr.IP.IsLoopback() {
		return nil, status.Error(codes.PermissionDenied, "local executor connection required")
	}
	if err := s.fixReportController.RecordFixReport(ctx, mapper.ProtoToFixReport(req)); err != nil {
		switch {
		case controller.IsInvalidRequest(err):
			return nil, status.Error(codes.InvalidArgument, err.Error())
		case errors.Is(err, storage.ErrAlreadyExists):
			return nil, status.Error(codes.AlreadyExists, err.Error())
		default:
			return nil, err
		}
	}
	return &pb.RecordFixReportResponse{}, nil
}

// GetRequestHistoryByID returns retained history for one request ID.
func (s *StovepipeServer) GetRequestHistoryByID(ctx context.Context, req *pb.GetRequestHistoryByIDRequest) (*pb.GetRequestHistoryByIDResponse, error) {
	history, err := s.requestHistoryController.GetRequestHistoryByID(ctx, mapper.ProtoToGetRequestHistoryByIDRequest(req))
	if err != nil {
		return nil, err
	}
	return mapper.RequestHistoryByIDToProto(history), nil
}

// GetRequestHistoryByURI returns retained histories for one commit URI.
func (s *StovepipeServer) GetRequestHistoryByURI(ctx context.Context, req *pb.GetRequestHistoryByURIRequest) (*pb.GetRequestHistoryByURIResponse, error) {
	histories, err := s.requestHistoryController.GetRequestHistoryByURI(ctx, mapper.ProtoToGetRequestHistoryByURIRequest(req))
	if err != nil {
		return nil, err
	}
	return &pb.GetRequestHistoryByURIResponse{Histories: mapper.RequestHistoriesToProto(histories)}, nil
}

// GetNearestGreenChange finds the first indexed change with a green project fact at or after the requested change.
func (s *StovepipeServer) GetNearestGreenChange(ctx context.Context, req *pb.GetNearestGreenChangeRequest) (*pb.GetNearestGreenChangeResponse, error) {
	result, err := s.nearestGreenController.GetNearestGreenChange(ctx, mapper.ProtoToNearestGreenChangeRequest(req))
	if err != nil {
		switch {
		case controller.IsInvalidRequest(err):
			return nil, status.Error(codes.InvalidArgument, err.Error())
		case sourcecontrol.IsNotFound(err):
			return nil, status.Error(codes.NotFound, err.Error())
		case sourcecontrol.IsTrunkPositionUnavailable(err):
			// Position-map lag is transient and retryable; it is not NotFound.
			return nil, status.Error(codes.Unavailable, "trunk position is not available yet")
		case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
			return nil, status.FromContextError(err).Err()
		default:
			return nil, status.Error(codes.Internal, "nearest green change lookup failed")
		}
	}
	return mapper.NearestGreenChangeResultToProto(result), nil
}

// GetProjectStatusByID returns the current validation status for a request ID.
func (s *StovepipeServer) GetProjectStatusByID(ctx context.Context, req *pb.GetProjectStatusByIDRequest) (*pb.GetProjectStatusByIDResponse, error) {
	result, err := s.projectStatusController.GetProjectStatus(ctx, mapper.ProtoToGetProjectStatusByIDRequest(req))
	if err != nil {
		return nil, err
	}
	return mapper.GetProjectStatusByIDResultToProto(result), nil
}

// GetProjectStatusByURI returns the current validation status for a commit.
func (s *StovepipeServer) GetProjectStatusByURI(ctx context.Context, req *pb.GetProjectStatusByURIRequest) (*pb.GetProjectStatusByURIResponse, error) {
	result, err := s.projectStatusController.GetProjectStatus(ctx, mapper.ProtoToGetProjectStatusByURIRequest(req))
	if err != nil {
		return nil, err
	}
	return mapper.GetProjectStatusByURIResultToProto(result), nil
}

// List returns one queue's current request summaries in acceptance-time order.
func (s *StovepipeServer) List(ctx context.Context, req *pb.ListRequest) (*pb.ListResponse, error) {
	result, err := s.listController.List(ctx, mapper.ProtoToListRequest(req))
	if err != nil {
		return nil, err
	}
	return mapper.ListResultToProto(result), nil
}

func (s *StovepipeServer) GetQueueStatus(ctx context.Context, req *pb.GetQueueStatusRequest) (*pb.GetQueueStatusResponse, error) {
	result, err := s.queueStatusController.GetQueueStatus(ctx, mapper.ProtoToGetQueueStatusRequest(req))
	if err != nil {
		switch {
		case controller.IsInvalidRequest(err):
			return nil, status.Error(codes.InvalidArgument, err.Error())
		case errors.Is(err, controller.ErrQueueStateNotFound):
			return nil, status.Error(codes.NotFound, err.Error())
		case errors.Is(err, controller.ErrCommitStateUnresolved):
			return nil, status.Error(codes.FailedPrecondition, err.Error())
		case errors.Is(err, queuelog.ErrInconsistentHistory):
			return nil, status.Error(codes.Internal, err.Error())
		case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
			return nil, status.FromContextError(err).Err()
		default:
			return nil, err
		}
	}
	return mapper.GetQueueStatusResultToProto(result), nil
}

func (s *StovepipeServer) ListOpenIssues(ctx context.Context, req *pb.ListOpenIssuesRequest) (*pb.ListOpenIssuesResponse, error) {
	result, err := s.openIssuesController.ListOpenIssues(ctx, mapper.ProtoToListOpenIssuesRequest(req))
	if err != nil {
		switch {
		case controller.IsInvalidRequest(err):
			return nil, status.Error(codes.InvalidArgument, err.Error())
		case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
			return nil, status.FromContextError(err).Err()
		default:
			return nil, err
		}
	}
	return mapper.ListOpenIssuesResultToProto(result), nil
}

func (s *StovepipeServer) ListProjects(ctx context.Context, req *pb.ListProjectsRequest) (*pb.ListProjectsResponse, error) {
	result, err := s.projectsController.ListProjects(ctx, mapper.ProtoToListProjectsRequest(req))
	if err != nil {
		switch {
		case controller.IsInvalidRequest(err):
			return nil, status.Error(codes.InvalidArgument, err.Error())
		case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
			return nil, status.FromContextError(err).Err()
		default:
			return nil, err
		}
	}
	return mapper.ListProjectsResultToProto(result), nil
}

func (s *StovepipeServer) ListBrokenProjects(ctx context.Context, req *pb.ListBrokenProjectsRequest) (*pb.ListBrokenProjectsResponse, error) {
	result, err := s.brokenProjectsController.ListBrokenProjects(ctx, mapper.ProtoToListBrokenProjectsRequest(req))
	if err != nil {
		switch {
		case controller.IsInvalidRequest(err):
			return nil, status.Error(codes.InvalidArgument, err.Error())
		case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
			return nil, status.FromContextError(err).Err()
		default:
			return nil, err
		}
	}
	return mapper.ListBrokenProjectsResultToProto(result), nil
}

func (s *StovepipeServer) ListProjectHistory(ctx context.Context, req *pb.ListProjectHistoryRequest) (*pb.ListProjectHistoryResponse, error) {
	result, err := s.projectHistoryController.ListProjectHistory(ctx, mapper.ProtoToListProjectHistoryRequest(req))
	if err != nil {
		switch {
		case controller.IsInvalidRequest(err):
			return nil, status.Error(codes.InvalidArgument, err.Error())
		case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
			return nil, status.FromContextError(err).Err()
		default:
			return nil, err
		}
	}
	return mapper.ListProjectHistoryResultToProto(result), nil
}

// GetIssuesByRequestID returns accepted results and their recording status.
func (s *StovepipeServer) GetIssuesByRequestID(ctx context.Context, req *pb.GetIssuesByRequestIDRequest) (*pb.GetIssuesByRequestIDResponse, error) {
	result, err := s.requestIssuesController.GetIssuesByRequestID(ctx, mapper.ProtoToGetIssuesByRequestIDRequest(req))
	if err != nil {
		switch {
		case controller.IsInvalidRequest(err):
			return nil, status.Error(codes.InvalidArgument, err.Error())
		case errors.Is(err, storage.ErrNotFound):
			return nil, status.Error(codes.NotFound, err.Error())
		case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
			return nil, status.FromContextError(err).Err()
		default:
			return nil, err
		}
	}
	return mapper.GetIssuesByRequestIDResultToProto(result), nil
}

// ListFixAttemptsByRequestID returns retained fix milestones for one request.
func (s *StovepipeServer) ListFixAttemptsByRequestID(ctx context.Context, req *pb.ListFixAttemptsByRequestIDRequest) (*pb.ListFixAttemptsByRequestIDResponse, error) {
	result, err := s.fixAttemptsController.ListFixAttemptsByRequestID(ctx, mapper.ProtoToListFixAttemptsByRequestIDRequest(req))
	if err != nil {
		switch {
		case controller.IsInvalidRequest(err):
			return nil, status.Error(codes.InvalidArgument, err.Error())
		case storage.IsNotFound(err):
			return nil, status.Error(codes.NotFound, err.Error())
		case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
			return nil, status.FromContextError(err).Err()
		default:
			return nil, err
		}
	}
	return mapper.ListFixAttemptsByRequestIDResultToProto(result), nil
}

func (s *StovepipeServer) ListRequestProjectsByIssue(ctx context.Context, req *pb.ListRequestProjectsByIssueRequest) (*pb.ListRequestProjectIssuesResponse, error) {
	result, err := s.projectIssuesController.ListRequestProjectsByIssue(ctx, mapper.ProtoToListRequestProjectsByIssueRequest(req))
	if err != nil {
		return nil, projectIssuesError(err)
	}
	return mapper.ListRequestProjectIssuesResultToProto(result), nil
}

func (s *StovepipeServer) ListRequestIssuesByProject(ctx context.Context, req *pb.ListRequestIssuesByProjectRequest) (*pb.ListRequestProjectIssuesResponse, error) {
	result, err := s.projectIssuesController.ListRequestIssuesByProject(ctx, mapper.ProtoToListRequestIssuesByProjectRequest(req))
	if err != nil {
		return nil, projectIssuesError(err)
	}
	return mapper.ListRequestProjectIssuesResultToProto(result), nil
}

func projectIssuesError(err error) error {
	switch {
	case controller.IsInvalidRequest(err):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, storage.ErrNotFound):
		return status.Error(codes.NotFound, err.Error())
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return status.FromContextError(err).Err()
	default:
		return err
	}
}

func (s *StovepipeServer) ListIssueHistory(ctx context.Context, req *pb.ListIssueHistoryRequest) (*pb.ListIssueHistoryResponse, error) {
	result, err := s.issueHistoryController.ListIssueHistory(ctx, mapper.ProtoToListIssueHistoryRequest(req))
	if err != nil {
		switch {
		case controller.IsInvalidRequest(err):
			return nil, status.Error(codes.InvalidArgument, err.Error())
		case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
			return nil, status.FromContextError(err).Err()
		default:
			return nil, err
		}
	}

	return mapper.ListIssueHistoryResultToProto(result), nil
}
