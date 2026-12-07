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

package controller

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/uber-go/tally"
	"github.com/uber/submitqueue/platform/base/change"
	"github.com/uber/submitqueue/platform/errs"
	"github.com/uber/submitqueue/platform/metrics"
	"github.com/uber/submitqueue/submitqueue/entity"
	"github.com/uber/submitqueue/submitqueue/extension/queueconfig"
	basestorage "github.com/uber/submitqueue/submitqueue/extension/storage"
	storage "github.com/uber/submitqueue/submitqueue/gateway/extension/storage"
	"go.uber.org/zap"
)

// ReviewRequestsController reads bounded pages of indexed review history.
type ReviewRequestsController interface {
	ListReviewRequests(context.Context, entity.ListReviewRequestsRequest) (entity.ListReviewRequestsResult, error)
}

type reviewRequestsController struct {
	reviewURIs change.ReviewURIParser
	logger     *zap.SugaredLogger
	scope      tally.Scope
	stores     storage.Factory
	queues     queueconfig.Store
	now        func() time.Time
}

// NewReviewRequestsController creates a queue-scoped review history reader.
func NewReviewRequestsController(logger *zap.SugaredLogger, scope tally.Scope, stores storage.Factory, queues queueconfig.Store, parser change.ReviewURIParser) ReviewRequestsController {
	return &reviewRequestsController{logger: logger, scope: scope.SubScope("review_requests_controller"), stores: stores, queues: queues, now: time.Now, reviewURIs: parser}
}

func (c *reviewRequestsController) ListReviewRequests(ctx context.Context, req entity.ListReviewRequestsRequest) (result entity.ListReviewRequestsResult, retErr error) {
	op := metrics.Begin(c.scope, "list", metrics.StorageLatencyBuckets)
	defer func() { op.Complete(retErr) }()
	if err := validateQueueIdentifier(req.Queue); err != nil {
		return result, err
	}
	if err := validateStoredIdentifier("review URI", string(req.ReviewURI)); err != nil {
		return result, err
	}
	if err := c.reviewURIs.ValidateReviewURI(req.ReviewURI); err != nil {
		return result, fmt.Errorf("invalid review identity: %w", ErrInvalidRequest)
	}
	if req.ChangeURI != "" {
		if err := validateStoredIdentifier("change URI", req.ChangeURI); err != nil {
			return result, err
		}
		review, err := c.reviewURIs.ParseReviewURI(req.ChangeURI)
		if err != nil || review != req.ReviewURI {
			return result, fmt.Errorf("invalid exact change scope: %w", ErrInvalidRequest)
		}
	}
	pageSize := int(req.PageSize)
	if pageSize == 0 {
		pageSize = defaultListPageSize
	}
	if pageSize < 0 || pageSize > maxListPageSize {
		return result, fmt.Errorf("invalid page size: %w", ErrInvalidRequest)
	}
	if _, err := c.queues.Get(ctx, req.Queue); err != nil {
		if errors.Is(err, queueconfig.ErrNotFound) {
			return result, errs.NewUserError(&UnrecognizedQueueError{Queue: req.Queue})
		}
		return result, fmt.Errorf("failed to look up queue %q: %w", req.Queue, err)
	}
	bounds, err := resolveReviewRequestRange(req, c.now().UnixMilli()+1)
	if err != nil {
		return result, err
	}
	bounds.Limit = pageSize + 1
	stores, err := c.stores.For(storage.Config{QueueName: req.Queue})
	if err != nil {
		return result, fmt.Errorf("failed to resolve review storage: %w", err)
	}
	mappings, err := stores.GetReviewRequestStore().List(ctx, bounds)
	if err != nil {
		return result, fmt.Errorf("failed to list review mappings: %w", err)
	}
	if len(mappings) > bounds.Limit {
		return result, &InternalConsistencyError{Message: "review mapping page exceeded its read bound"}
	}
	result.Requests = make([]entity.RequestSummary, 0, min(len(mappings), pageSize))
	result.IndexedOnly = true
	summaries := stores.GetRequestSummaryStore()
	for _, mapping := range mappings[:min(len(mappings), pageSize)] {
		summary, err := c.readReviewRequestSummary(ctx, summaries, req, bounds, mapping)
		if err != nil {
			return entity.ListReviewRequestsResult{}, err
		}
		result.Requests = append(result.Requests, summary)
	}
	if len(mappings) > pageSize {
		last := mappings[pageSize-1]
		result.NextPageToken, err = encodeReviewRequestToken(reviewRequestToken{Version: 2, Queue: req.Queue, ReviewURI: req.ReviewURI, ChangeURI: req.ChangeURI, ReceivedBeforeMs: bounds.ReceivedBeforeMs, LastReceivedAtMs: last.ReceivedAtMs, LastRequestID: last.RequestID})
		if err != nil {
			return entity.ListReviewRequestsResult{}, fmt.Errorf("failed to encode review cursor: %w", err)
		}
	}
	c.logger.Debugw("review requests listed", "queue", req.Queue, "request_count", len(result.Requests), "has_next_page", result.NextPageToken != "")
	return result, nil
}

func (c *reviewRequestsController) readReviewRequestSummary(ctx context.Context, store basestorage.RequestSummaryStore, req entity.ListReviewRequestsRequest, bounds basestorage.ReviewRequestRange, mapping entity.ReviewRequest) (entity.RequestSummary, error) {
	if mapping.Queue != req.Queue || mapping.ReviewURI != req.ReviewURI || mapping.ChangeURI != req.ChangeURI || mapping.ReceivedAtMs <= 0 || mapping.ReceivedAtMs >= bounds.ReceivedBeforeMs || mapping.RequestID == "" ||
		(bounds.Before.ReceivedAtMs > 0 && (mapping.ReceivedAtMs > bounds.Before.ReceivedAtMs || (mapping.ReceivedAtMs == bounds.Before.ReceivedAtMs && mapping.RequestID >= bounds.Before.RequestID))) {
		return entity.RequestSummary{}, &InternalConsistencyError{Message: "review mapping disagrees with its key range"}
	}
	summary, err := readListSummary(ctx, store, req.Queue, entity.RequestReceipt{Queue: mapping.Queue, ReceivedAtMs: mapping.ReceivedAtMs, RequestID: mapping.RequestID})
	if err != nil {
		return entity.RequestSummary{}, err
	}
	if !c.summaryMatchesReview(summary, req) {
		return entity.RequestSummary{}, &InternalConsistencyError{Message: "review mapping disagrees with its public summary"}
	}
	return summary, nil
}

func (c *reviewRequestsController) summaryMatchesReview(summary entity.RequestSummary, req entity.ListReviewRequestsRequest) bool {
	for _, uri := range summary.ChangeURIs {
		review, err := c.reviewURIs.ParseReviewURI(uri)
		if err == nil && review == req.ReviewURI && (req.ChangeURI == "" || uri == req.ChangeURI) {
			return true
		}
	}
	return false
}
