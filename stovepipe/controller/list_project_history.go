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

//go:generate mockgen -source=list_project_history.go -destination=mock/list_project_history_mock.go -package=mock

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"time"

	"github.com/uber-go/tally"
	"github.com/uber/submitqueue/platform/metrics"
	"github.com/uber/submitqueue/stovepipe/entity"
	"github.com/uber/submitqueue/stovepipe/extension/storage"
	"go.uber.org/zap"
)

// ListProjectHistoryController reads retained project observations across requests.
type ListProjectHistoryController interface {
	ListProjectHistory(context.Context, entity.ListProjectHistoryRequest) (entity.ListProjectHistoryResult, error)
}

type listProjectHistoryController struct {
	logger           *zap.SugaredLogger
	scope            tally.Scope
	stores           storage.Factory
	configuredQueues map[string]struct{}
	now              func() time.Time
}

const (
	projectHistoryPageTokenVersion = 2
	maxProjectHistoryRequests      = 200
	maxProjectHistoryEntries       = 200
)

type projectHistoryPageToken struct {
	Version             int                             `json:"version"`
	Queue               string                          `json:"queue"`
	Project             string                          `json:"project"`
	AcceptedAtOrAfterMs int64                           `json:"accepted_at_or_after_ms"`
	AcceptedBeforeMs    int64                           `json:"accepted_before_ms"`
	Before              storage.RequestAcceptanceCursor `json:"before"`
	AfterProject        string                          `json:"after_project"`
}

// NewListProjectHistoryController restricts reads to configured queues.
func NewListProjectHistoryController(logger *zap.SugaredLogger, scope tally.Scope, stores storage.Factory, configuredQueues []string) ListProjectHistoryController {
	queues := make(map[string]struct{}, len(configuredQueues))
	for _, queue := range configuredQueues {
		queues[queue] = struct{}{}
	}

	return &listProjectHistoryController{
		logger:           logger,
		scope:            scope.SubScope("list_project_history_controller"),
		stores:           stores,
		configuredQueues: queues,
		now:              time.Now,
	}
}

func (c *listProjectHistoryController) ListProjectHistory(ctx context.Context, req entity.ListProjectHistoryRequest) (result entity.ListProjectHistoryResult, retErr error) {
	op := metrics.Begin(c.scope, "list", metrics.StorageLatencyBuckets, metrics.TagsFromContext(ctx)...)
	defer func() { op.Complete(retErr) }()

	if req.Queue == "" || len(req.Queue) > maxHistoryIdentifierBytes {
		return result, fmt.Errorf("queue must be nonempty and at most %d bytes: %w", maxHistoryIdentifierBytes, ErrInvalidRequest)
	}
	if _, ok := c.configuredQueues[req.Queue]; !ok {
		return result, fmt.Errorf("queue %q is not configured: %w", req.Queue, ErrInvalidRequest)
	}
	if len(req.Project) > 1020 {
		return result, fmt.Errorf("project must be at most 1020 bytes: %w", ErrInvalidRequest)
	}

	token, err := resolveProjectHistoryPageToken(req, c.now().UnixMilli())
	if err != nil {
		return result, err
	}

	store, err := c.stores.For(storage.Config{QueueName: req.Queue})
	if err != nil {
		return result, fmt.Errorf("resolve project history storage: %w", err)
	}

	bounds := storage.RequestAcceptanceRange{
		AcceptedAtOrAfterMs: token.AcceptedAtOrAfterMs,
		AcceptedBeforeMs:    token.AcceptedBeforeMs,
		Before:              token.Before,
	}

	pageSize := int(req.PageSize)
	if pageSize == 0 {
		pageSize = defaultListPageSize
	}

	scan, err := scanProjectHistoryPage(ctx, store, req.Project, bounds, token.AfterProject, pageSize)
	if err != nil {
		return result, err
	}

	result.AcceptedAtOrAfterMs = token.AcceptedAtOrAfterMs
	result.AcceptedBeforeMs = token.AcceptedBeforeMs
	result.Entries = scan.entries

	if scan.hasMore {
		token.Before = storage.RequestAcceptanceCursor{AcceptedAtMs: scan.last.AcceptedAtMs, RequestID: scan.last.RequestID}
		token.AfterProject = scan.afterProject
		data, err := json.Marshal(token)
		if err != nil {
			return entity.ListProjectHistoryResult{}, fmt.Errorf("encode project history continuation: %w", err)
		}

		result.NextPageToken = base64.RawURLEncoding.EncodeToString(data)
	}

	c.logger.Debugw("project history listed",
		"queue", req.Queue,
		"project", req.Project,
		"observation_count", len(result.Entries),
		"has_next_page", result.NextPageToken != "",
	)
	return result, nil
}

type projectHistoryPageScan struct {
	entries      []entity.ProjectLog
	last         entity.ProjectLogByAcceptance // Last examined entry, even if skipped.
	afterProject string
	hasMore      bool
}

func scanProjectHistoryPage(ctx context.Context, store storage.Storage, project string, bounds storage.RequestAcceptanceRange, afterProject string, pageSize int) (projectHistoryPageScan, error) {
	scan := projectHistoryPageScan{
		entries:      make([]entity.ProjectLog, 0, pageSize),
		afterProject: afterProject,
	}
	projectLogsByAcceptance := store.GetProjectLogByAcceptanceStore()
	inspected := 0
	inspectedEntries := 0

	for {
		if err := ctx.Err(); err != nil {
			return projectHistoryPageScan{}, err
		}

		want := min(pageSize-len(scan.entries), maxProjectHistoryRequests-inspected)
		bounds.Limit = want + 1
		var batch []entity.ProjectLogByAcceptance
		var err error
		if project == "" {
			batch, err = projectLogsByAcceptance.List(ctx, bounds)
		} else {
			batch, err = projectLogsByAcceptance.ListByProject(ctx, project, bounds)
		}
		if err != nil {
			return projectHistoryPageScan{}, fmt.Errorf("read project history requests: %w", err)
		}
		if scan.afterProject != "" {
			// Before normally excludes this request; a partial project page must resume within it first.
			batch = append([]entity.ProjectLogByAcceptance{{RequestID: bounds.Before.RequestID, AcceptedAtMs: bounds.Before.AcceptedAtMs}}, batch...)
		}

		for i, request := range batch[:min(len(batch), want)] {
			if err := ctx.Err(); err != nil {
				return projectHistoryPageScan{}, err
			}

			scan.last = request
			inspected++

			requestScan, err := scanRequestProjectHistory(ctx, store, request.RequestID, project,
				scan.afterProject, pageSize-len(scan.entries), maxProjectHistoryEntries-inspectedEntries)
			if err != nil {
				return projectHistoryPageScan{}, err
			}

			scan.entries = append(scan.entries, requestScan.entries...)
			inspectedEntries += requestScan.inspected
			scan.afterProject = requestScan.resumeAfter

			if scan.afterProject != "" {
				scan.hasMore = true
				return scan, nil
			}
			if len(scan.entries) == pageSize || inspectedEntries == maxProjectHistoryEntries {
				scan.hasMore = len(batch) > i+1
				return scan, nil
			}
		}

		if err := ctx.Err(); err != nil {
			return projectHistoryPageScan{}, err
		}
		if len(batch) <= want {
			return scan, nil
		}
		if inspected == maxProjectHistoryRequests {
			scan.hasMore = true
			return scan, nil
		}

		bounds.Before = storage.RequestAcceptanceCursor{AcceptedAtMs: scan.last.AcceptedAtMs, RequestID: scan.last.RequestID}
	}
}

type requestProjectHistoryScan struct {
	entries     []entity.ProjectLog
	inspected   int
	resumeAfter string
}

func scanRequestProjectHistory(ctx context.Context, store storage.Storage, requestID int64, project, afterProject string, pageSize, budget int) (requestProjectHistoryScan, error) {
	var scan requestProjectHistoryScan
	if err := entity.ValidateRequestID(requestID); err != nil {
		return scan, fmt.Errorf("invalid project history acceptance mapping: %w", err)
	}
	if err := ctx.Err(); err != nil {
		return scan, err
	}
	logs := store.GetProjectLogStore()
	limit := min(pageSize, budget)
	var rows []entity.ProjectLog
	if project == "" {
		var err error
		rows, err = logs.List(ctx, requestID, storage.ProjectLogRange{AfterProject: afterProject, Limit: limit + 1})
		if err != nil {
			return scan, fmt.Errorf("read request project logs: %w", err)
		}
	} else {
		log, err := logs.Get(ctx, project, requestID)
		if storage.IsNotFound(err) {
			return scan, nil
		}
		if err != nil {
			return scan, fmt.Errorf("read request project log: %w", err)
		}
		rows = []entity.ProjectLog{log}
	}
	for _, log := range rows[:min(len(rows), limit)] {
		if err := ctx.Err(); err != nil {
			return requestProjectHistoryScan{}, err
		}
		if log.RequestID != requestID || (project != "" && log.Project != project) {
			return requestProjectHistoryScan{}, fmt.Errorf("project history observation has a different identity")
		}
		if err := log.Validate(); err != nil {
			return requestProjectHistoryScan{}, fmt.Errorf("invalid project history observation: %w", err)
		}
		scan.entries = append(scan.entries, log)
		scan.inspected++
	}
	if err := ctx.Err(); err != nil {
		return requestProjectHistoryScan{}, err
	}
	if len(rows) > limit {
		scan.resumeAfter = rows[limit-1].Project
	}
	return scan, nil
}

func resolveProjectHistoryPageToken(req entity.ListProjectHistoryRequest, nowMs int64) (projectHistoryPageToken, error) {
	token := projectHistoryPageToken{
		Version:          projectHistoryPageTokenVersion,
		Queue:            req.Queue,
		Project:          req.Project,
		AcceptedBeforeMs: nowMs,
	}
	if req.PageSize < 0 || req.PageSize > maxListPageSize {
		return token, fmt.Errorf("invalid project history page size: %w", ErrInvalidRequest)
	}

	if req.PageToken == "" {
		if req.HasAcceptedAtOrAfterMs {
			token.AcceptedAtOrAfterMs = req.AcceptedAtOrAfterMs
		}
		if req.HasAcceptedBeforeMs {
			token.AcceptedBeforeMs = req.AcceptedBeforeMs
		}

		if token.AcceptedAtOrAfterMs < 0 || token.AcceptedBeforeMs <= token.AcceptedAtOrAfterMs {
			return token, fmt.Errorf("invalid project history request window: %w", ErrInvalidRequest)
		}

		return token, nil
	}

	data, err := base64.RawURLEncoding.Strict().DecodeString(req.PageToken)
	if err != nil {
		return token, fmt.Errorf("invalid project history continuation: %w", ErrInvalidRequest)
	}

	token = projectHistoryPageToken{}
	if err := json.Unmarshal(data, &token); err != nil {
		return token, fmt.Errorf("invalid project history continuation: %w", ErrInvalidRequest)
	}

	if token.Version != projectHistoryPageTokenVersion ||
		token.Queue != req.Queue ||
		token.Project != req.Project ||
		(req.HasAcceptedAtOrAfterMs && req.AcceptedAtOrAfterMs != token.AcceptedAtOrAfterMs) ||
		(req.HasAcceptedBeforeMs && req.AcceptedBeforeMs != token.AcceptedBeforeMs) {
		return token, fmt.Errorf("project history continuation does not match the project and request window: %w", ErrInvalidRequest)
	}

	if token.Project != "" && token.AfterProject != "" {
		return token, fmt.Errorf("exact-project history cannot include a project cursor: %w", ErrInvalidRequest)
	}
	if len(token.AfterProject) > 1020 {
		return token, fmt.Errorf("project history cursor exceeds identifier limits: %w", ErrInvalidRequest)
	}

	if token.AcceptedAtOrAfterMs < 0 ||
		token.AcceptedBeforeMs <= token.AcceptedAtOrAfterMs ||
		token.Before.AcceptedAtMs <= 0 ||
		token.Before.AcceptedAtMs < token.AcceptedAtOrAfterMs ||
		token.Before.AcceptedAtMs >= token.AcceptedBeforeMs ||
		entity.ValidateRequestID(token.Before.RequestID) != nil {
		return token, fmt.Errorf("invalid project history request position: %w", ErrInvalidRequest)
	}

	return token, nil
}
