// Copyright (c) 2025 Uber Technologies, Inc.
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
	"fmt"
	"sort"

	"github.com/uber-go/tally"
	"github.com/uber/submitqueue/platform/base/change"
	"github.com/uber/submitqueue/platform/base/id"
	"github.com/uber/submitqueue/platform/errs"
	"github.com/uber/submitqueue/platform/metrics"
	"github.com/uber/submitqueue/submitqueue/entity"
	basestorage "github.com/uber/submitqueue/submitqueue/extension/storage"
	storage "github.com/uber/submitqueue/submitqueue/gateway/extension/storage"
	"go.uber.org/zap"
)

// RequestHistoryController handles retained request-log history lookups.
type RequestHistoryController interface {
	GetRequestHistoryByID(ctx context.Context, req entity.GetRequestHistoryByIDRequest) ([]entity.RequestLog, error)
	GetRequestHistoryByChangeURI(ctx context.Context, req entity.GetRequestHistoryByChangeURIRequest) ([]entity.RequestHistory, error)
}

var _ RequestHistoryController = (*requestHistoryController)(nil)

type requestHistoryController struct {
	logger         *zap.SugaredLogger
	metricsScope   tally.Scope
	stores         storage.Factory
	identityParser change.URIParser
}

// NewRequestHistoryController creates a gateway request-history controller.
func NewRequestHistoryController(logger *zap.SugaredLogger, scope tally.Scope, stores storage.Factory, identityParser change.URIParser) RequestHistoryController {
	return &requestHistoryController{
		logger:         logger,
		metricsScope:   scope.SubScope("request_history_controller"),
		stores:         stores,
		identityParser: identityParser,
	}
}

// GetRequestHistoryByID returns every retained request-log event for one sqid.
func (c *requestHistoryController) GetRequestHistoryByID(ctx context.Context, req entity.GetRequestHistoryByIDRequest) (logs []entity.RequestLog, retErr error) {
	op := metrics.Begin(c.metricsScope, "get_by_id", metrics.StorageLatencyBuckets)
	defer func() { op.Complete(retErr) }()

	if err := validateResourceID("sqid", req.ID); err != nil {
		return nil, fmt.Errorf("GetRequestHistoryByID invalid request: %w", err)
	}
	if err := validateQueueIdentifier(req.Queue); err != nil {
		return nil, fmt.Errorf("GetRequestHistoryByID invalid queue: %w", err)
	}

	stores, err := c.stores.For(storage.Config{QueueName: req.Queue})
	if err != nil {
		return nil, fmt.Errorf("GetRequestHistoryByID failed to resolve storage for queue %q: %w", req.Queue, err)
	}

	logs, err = stores.GetRequestLogStore().List(ctx, req.ID)
	if err != nil {
		if basestorage.IsNotFound(err) {
			return nil, errs.NewUserError(&RequestNotFoundError{Sqid: req.ID})
		}
		return nil, fmt.Errorf("GetRequestHistoryByID failed to list request logs sqid=%s: %w", req.ID, err)
	}

	c.logger.Debugw("request history retrieved",
		"sqid", req.ID,
		"event_count", len(logs),
	)
	return logs, nil
}

// GetRequestHistoryByChangeURI returns retained histories for an exact pinned change URI.
func (c *requestHistoryController) GetRequestHistoryByChangeURI(ctx context.Context, req entity.GetRequestHistoryByChangeURIRequest) (result []entity.RequestHistory, retErr error) {
	op := metrics.Begin(c.metricsScope, "get_by_change_uri", metrics.StorageLatencyBuckets)
	defer func() { op.Complete(retErr) }()

	if err := validateStoredIdentifier("change URI", req.ChangeURI); err != nil {
		return nil, fmt.Errorf("GetRequestHistoryByChangeURI invalid request: %w", err)
	}
	if err := validateQueueIdentifier(req.Queue); err != nil {
		return nil, fmt.Errorf("GetRequestHistoryByChangeURI invalid queue: %w", err)
	}

	reviewURI, err := parseExactChangeReviewURI(c.identityParser, req.ChangeURI)
	if err != nil {
		return nil, err
	}

	stores, err := c.stores.For(storage.Config{QueueName: req.Queue})
	if err != nil {
		return nil, fmt.Errorf("GetRequestHistoryByChangeURI failed to resolve storage for queue %q: %w", req.Queue, err)
	}
	logStore := stores.GetRequestLogStore()

	mappings, err := stores.GetRequestURIStore().ListByChangeURI(ctx, reviewURI, req.ChangeURI, basestorage.RequestReceiptCursor{}, maxChangeRequestResults+1)
	if err != nil {
		return nil, fmt.Errorf("GetRequestHistoryByChangeURI failed to list request mappings change_uri=%s: %w", req.ChangeURI, err)
	}
	if len(mappings) == 0 {
		return nil, errs.NewUserError(&RequestNotFoundError{ChangeURI: req.ChangeURI})
	}
	if len(mappings) > maxChangeRequestResults {
		return nil, errs.NewUserError(&TooManyChangeRequestsError{ChangeURI: req.ChangeURI, Limit: maxChangeRequestResults})
	}

	histories := make([]entity.RequestHistory, 0, len(mappings))
	for _, mapping := range mappings {
		if err := id.Validate(mapping.RequestID); err != nil {
			return nil, &InternalConsistencyError{Message: fmt.Sprintf("invalid mapped sqid %q: %v", mapping.RequestID, err)}
		}
		logs, err := logStore.List(ctx, mapping.RequestID)
		if err != nil {
			if basestorage.IsNotFound(err) {
				continue
			}
			return nil, fmt.Errorf("GetRequestHistoryByChangeURI failed to list request logs change_uri=%s sqid=%s: %w", req.ChangeURI, mapping.RequestID, err)
		}
		histories = append(histories, entity.RequestHistory{
			RequestID: mapping.RequestID,
			Events:    append([]entity.RequestLog{}, logs...),
		})
	}
	if len(histories) == 0 {
		return nil, errs.NewUserError(&RequestNotFoundError{ChangeURI: req.ChangeURI})
	}

	sort.Slice(histories, func(i, j int) bool {
		comparison, _ := id.Compare(histories[i].RequestID, histories[j].RequestID)
		return comparison < 0
	})

	result = histories
	c.logger.Debugw("request histories retrieved",
		"change_uri", req.ChangeURI,
		"request_count", len(result),
	)
	return result, nil
}
