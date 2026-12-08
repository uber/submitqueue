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

//go:generate mockgen -source=list_projects.go -destination=mock/list_projects_mock.go -package=mock

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"

	"github.com/uber-go/tally"
	"github.com/uber/submitqueue/platform/metrics"
	"github.com/uber/submitqueue/stovepipe/entity"
	"github.com/uber/submitqueue/stovepipe/extension/storage"
	"go.uber.org/zap"
)

const projectsPageTokenVersion = 1

type projectsPageToken struct {
	Version      int    `json:"version"`
	Queue        string `json:"queue"`
	AfterProject string `json:"after_project"`
}

// ListProjectsController lists tracked projects within a configured queue.
type ListProjectsController interface {
	ListProjects(context.Context, entity.ListProjectsRequest) (entity.ListProjectsResult, error)
}

type listProjectsController struct {
	logger           *zap.SugaredLogger
	scope            tally.Scope
	stores           storage.Factory
	configuredQueues map[string]struct{}
}

// NewListProjectsController restricts project listing to configured queues.
func NewListProjectsController(logger *zap.SugaredLogger, scope tally.Scope, stores storage.Factory, configuredQueues []string) ListProjectsController {
	queues := make(map[string]struct{}, len(configuredQueues))
	for _, queue := range configuredQueues {
		queues[queue] = struct{}{}
	}
	return &listProjectsController{
		logger:           logger,
		scope:            scope.SubScope("list_projects_controller"),
		stores:           stores,
		configuredQueues: queues,
	}
}

func (c *listProjectsController) ListProjects(ctx context.Context, req entity.ListProjectsRequest) (result entity.ListProjectsResult, retErr error) {
	op := metrics.Begin(c.scope, "list", metrics.StorageLatencyBuckets, metrics.TagsFromContext(ctx)...)
	defer func() { op.Complete(retErr) }()

	if req.Queue == "" {
		return result, fmt.Errorf("ListProjects requires a queue: %w", ErrInvalidRequest)
	}
	if _, ok := c.configuredQueues[req.Queue]; !ok {
		return result, fmt.Errorf("ListProjects queue %q is not configured: %w", req.Queue, ErrInvalidRequest)
	}

	bounds, err := resolveProjectSummaryRange(req)
	if err != nil {
		return result, err
	}

	stores, err := c.stores.For(storage.Config{QueueName: req.Queue})
	if err != nil {
		return result, fmt.Errorf("resolve project summary storage for queue %q: %w", req.Queue, err)
	}

	summaries, err := stores.GetProjectSummaryStore().List(ctx, bounds)
	if err != nil {
		return result, fmt.Errorf("list project summaries for queue %q: %w", req.Queue, err)
	}
	pageSize := bounds.Limit - 1
	result.Projects = summaries[:min(len(summaries), pageSize)]
	for _, summary := range result.Projects {
		if err := summary.Validate(); err != nil {
			return entity.ListProjectsResult{}, fmt.Errorf("invalid project summary: %w", err)
		}
	}
	if len(summaries) > pageSize {
		token, err := encodeProjectsPageToken(projectsPageToken{Version: projectsPageTokenVersion, Queue: req.Queue, AfterProject: result.Projects[len(result.Projects)-1].Project})
		if err != nil {
			return entity.ListProjectsResult{}, fmt.Errorf("encode project continuation: %w", err)
		}
		result.NextPageToken = token
	}

	c.logger.Debugw("queue projects listed", "queue", req.Queue, "project_count", len(result.Projects), "has_next_page", result.NextPageToken != "")
	return result, nil
}

func resolveProjectSummaryRange(req entity.ListProjectsRequest) (storage.ProjectSummaryRange, error) {
	if req.PageSize < 0 || req.PageSize > maxListPageSize {
		return storage.ProjectSummaryRange{}, fmt.Errorf("ListProjects page_size must be between 0 and %d: %w", maxListPageSize, ErrInvalidRequest)
	}
	pageSize := int(req.PageSize)
	if pageSize == 0 {
		pageSize = defaultListPageSize
	}
	bounds := storage.ProjectSummaryRange{Limit: pageSize + 1}
	if req.PageToken != "" {
		token, err := decodeProjectsPageToken(req.PageToken)
		if err != nil {
			return storage.ProjectSummaryRange{}, err
		}
		if token.Queue != req.Queue {
			return storage.ProjectSummaryRange{}, fmt.Errorf("ListProjects page_token does not match the queue: %w", ErrInvalidRequest)
		}
		bounds.AfterProject = token.AfterProject
	}
	return bounds, nil
}

func encodeProjectsPageToken(token projectsPageToken) (string, error) {
	contents, err := json.Marshal(token)
	if err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(contents), nil
}

func decodeProjectsPageToken(encoded string) (projectsPageToken, error) {
	contents, err := base64.RawURLEncoding.Strict().DecodeString(encoded)
	if err != nil {
		return projectsPageToken{}, fmt.Errorf("ListProjects invalid page_token encoding: %w", ErrInvalidRequest)
	}
	var token projectsPageToken
	if err := json.Unmarshal(contents, &token); err != nil {
		return projectsPageToken{}, fmt.Errorf("ListProjects invalid page_token contents: %w", ErrInvalidRequest)
	}
	if token.Version != projectsPageTokenVersion || token.Queue == "" || token.AfterProject == "" {
		return projectsPageToken{}, fmt.Errorf("ListProjects invalid page_token fields: %w", ErrInvalidRequest)
	}
	if len(token.AfterProject) > 1020 {
		return projectsPageToken{}, fmt.Errorf("ListProjects page_token key exceeds identifier limits: %w", ErrInvalidRequest)
	}
	return token, nil
}
