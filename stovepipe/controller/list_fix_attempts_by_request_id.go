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

//go:generate mockgen -source=list_fix_attempts_by_request_id.go -destination=mock/list_fix_attempts_by_request_id_mock.go -package=mock

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"unicode/utf8"

	"github.com/uber-go/tally"
	"github.com/uber/submitqueue/platform/errs"
	"github.com/uber/submitqueue/platform/metrics"
	"github.com/uber/submitqueue/stovepipe/entity"
	"github.com/uber/submitqueue/stovepipe/extension/storage"
)

const fixAttemptsPageTokenVersion = 1

type fixAttemptsPageToken struct {
	Version int    `json:"version"`
	Queue   string `json:"queue"`
	// Request is the canonical decimal scope; retain the existing token spelling.
	Request string `json:"request_id"`
	// Byte slices retain the exact storage position even after skipping an invalid UTF-8 identity.
	Executor []byte `json:"executor_id"`
	Fix      []byte `json:"fix_id"`
}

// ListFixAttemptsByRequestIDController reads retained fix milestones.
type ListFixAttemptsByRequestIDController interface {
	ListFixAttemptsByRequestID(context.Context, entity.ListFixAttemptsByRequestIDRequest) (entity.ListFixAttemptsByRequestIDResult, error)
}

type listFixAttemptsByRequestIDController struct {
	scope  tally.Scope
	stores storage.Factory
	queues map[string]struct{}
}

// NewListFixAttemptsByRequestIDController restricts fix summary reads to configured queues.
func NewListFixAttemptsByRequestIDController(scope tally.Scope, stores storage.Factory, configuredQueues []string) ListFixAttemptsByRequestIDController {
	queues := make(map[string]struct{}, len(configuredQueues))
	for _, queue := range configuredQueues {
		queues[queue] = struct{}{}
	}
	return &listFixAttemptsByRequestIDController{scope: scope.SubScope("list_fix_attempts_by_request_id_controller"), stores: stores, queues: queues}
}

func (c *listFixAttemptsByRequestIDController) ListFixAttemptsByRequestID(ctx context.Context, req entity.ListFixAttemptsByRequestIDRequest) (result entity.ListFixAttemptsByRequestIDResult, retErr error) {
	op := metrics.Begin(c.scope, "list", metrics.StorageLatencyBuckets, metrics.TagsFromContext(ctx)...)
	defer func() { op.Complete(retErr) }()
	if _, ok := c.queues[req.Queue]; req.Queue == "" || !ok {
		return result, fmt.Errorf("queue %q is not configured: %w", req.Queue, ErrInvalidRequest)
	}
	if err := validateRequestID(req.RequestID); err != nil {
		return result, err
	}
	bounds, err := resolveFixAttemptsRange(req)
	if err != nil {
		return result, err
	}
	stores, err := c.stores.For(storage.Config{QueueName: req.Queue})
	if err != nil {
		return result, fmt.Errorf("resolve fix attempt storage: %w", err)
	}
	if _, err := stores.GetRequestSummaryStore().Get(ctx, req.RequestID); err != nil {
		if storage.IsNotFound(err) {
			return result, errs.NewUserError(fmt.Errorf("request %d is not retained in queue %q: %w", req.RequestID, req.Queue, err))
		}
		return result, fmt.Errorf("read request summary: %w", err)
	}
	attempts, err := stores.GetFixSummaryStore().List(ctx, req.RequestID, bounds)
	if err != nil {
		return result, fmt.Errorf("list fix attempts: %w", err)
	}
	pageSize := bounds.Limit - 1
	scanned := attempts[:min(len(attempts), pageSize)]
	for _, attempt := range scanned {
		if utf8.ValidString(attempt.ExecutorID) && utf8.ValidString(attempt.FixID) {
			result.FixAttempts = append(result.FixAttempts, attempt)
		}
	}
	if len(attempts) > pageSize {
		last := scanned[pageSize-1]
		data, err := json.Marshal(fixAttemptsPageToken{Version: fixAttemptsPageTokenVersion,
			Queue: req.Queue, Request: entity.FormatRequestID(req.RequestID), Executor: []byte(last.ExecutorID), Fix: []byte(last.FixID)})
		if err != nil {
			return entity.ListFixAttemptsByRequestIDResult{}, fmt.Errorf("encode fix attempts continuation: %w", err)
		}
		result.NextPageToken = base64.RawURLEncoding.EncodeToString(data)
	}
	return result, nil
}

func resolveFixAttemptsRange(req entity.ListFixAttemptsByRequestIDRequest) (storage.FixSummaryRange, error) {
	if req.PageSize < 0 || req.PageSize > maxListPageSize {
		return storage.FixSummaryRange{}, fmt.Errorf("page_size must be between 0 and %d: %w", maxListPageSize, ErrInvalidRequest)
	}
	pageSize := int(req.PageSize)
	if pageSize == 0 {
		pageSize = defaultListPageSize
	}
	bounds := storage.FixSummaryRange{Limit: pageSize + 1}
	if req.PageToken == "" {
		return bounds, nil
	}
	data, err := base64.RawURLEncoding.Strict().DecodeString(req.PageToken)
	if err != nil {
		return storage.FixSummaryRange{}, fmt.Errorf("invalid fix attempts page_token encoding: %w", ErrInvalidRequest)
	}
	var token fixAttemptsPageToken
	if err := json.Unmarshal(data, &token); err != nil || token.Version != fixAttemptsPageTokenVersion ||
		token.Queue != req.Queue || token.Request != entity.FormatRequestID(req.RequestID) ||
		len(token.Executor) == 0 || len(token.Executor) > 128 || len(token.Fix) == 0 || len(token.Fix) > 255 {
		return storage.FixSummaryRange{}, fmt.Errorf("invalid fix attempts page_token: %w", ErrInvalidRequest)
	}
	bounds.AfterExecutorID, bounds.AfterFixID = string(token.Executor), string(token.Fix)
	return bounds, nil
}
