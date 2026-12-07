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
	pb "github.com/uber/submitqueue/api/submitqueue/gateway/protopb"
	"github.com/uber/submitqueue/platform/base/change"
	"github.com/uber/submitqueue/submitqueue/entity"
)

// ProtoToListReviewRequestsRequest maps review scope and continuation.
func ProtoToListReviewRequestsRequest(req *pb.ListReviewRequestsRequest) entity.ListReviewRequestsRequest {
	return entity.ListReviewRequestsRequest{Queue: req.GetQueue(), ReviewURI: change.ReviewURI(req.GetReviewUri()), ChangeURI: req.GetChangeUri(), PageSize: req.GetPageSize(), PageToken: req.GetPageToken()}
}

// ListReviewRequestsResultToProto preserves explicit index-only coverage.
func ListReviewRequestsResultToProto(result entity.ListReviewRequestsResult) *pb.ListReviewRequestsResponse {
	return &pb.ListReviewRequestsResponse{Requests: RequestSummariesToProto(result.Requests), NextPageToken: result.NextPageToken, IndexedOnly: result.IndexedOnly}
}
