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

//go:generate mockgen -source=list_broken_projects.go -destination=mock/list_broken_projects_mock.go -package=mock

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

const (
	brokenProjectsPageTokenVersion = 1
	maxBrokenProjectCandidates     = 500
)

type brokenProjectsPageToken struct {
	Version     int    `json:"version"`
	Queue       string `json:"queue"`
	LastProject string `json:"last_project"`
}

// ListBrokenProjectsController lists current broken projects within a configured queue.
type ListBrokenProjectsController interface {
	ListBrokenProjects(context.Context, entity.ListBrokenProjectsRequest) (entity.ListBrokenProjectsResult, error)
}

type listBrokenProjectsController struct {
	logger           *zap.SugaredLogger
	scope            tally.Scope
	stores           storage.Factory
	configuredQueues map[string]struct{}
}

// NewListBrokenProjectsController restricts broken-project listing to configured queues.
func NewListBrokenProjectsController(logger *zap.SugaredLogger, scope tally.Scope, stores storage.Factory, configuredQueues []string) ListBrokenProjectsController {
	queues := make(map[string]struct{}, len(configuredQueues))
	for _, queue := range configuredQueues {
		queues[queue] = struct{}{}
	}
	return &listBrokenProjectsController{
		logger:           logger,
		scope:            scope.SubScope("list_broken_projects_controller"),
		stores:           stores,
		configuredQueues: queues,
	}
}

func (c *listBrokenProjectsController) ListBrokenProjects(ctx context.Context, req entity.ListBrokenProjectsRequest) (result entity.ListBrokenProjectsResult, retErr error) {
	op := metrics.Begin(c.scope, "list", metrics.StorageLatencyBuckets, metrics.TagsFromContext(ctx)...)
	defer func() { op.Complete(retErr) }()

	if req.Queue == "" {
		return result, fmt.Errorf("ListBrokenProjects requires a queue: %w", ErrInvalidRequest)
	}
	if _, ok := c.configuredQueues[req.Queue]; !ok {
		return result, fmt.Errorf("ListBrokenProjects queue %q is not configured: %w", req.Queue, ErrInvalidRequest)
	}

	bounds, err := resolveBrokenProjectRange(req)
	if err != nil {
		return result, err
	}

	stores, err := c.stores.For(storage.Config{QueueName: req.Queue})
	if err != nil {
		return result, fmt.Errorf("resolve broken project storage for queue %q: %w", req.Queue, err)
	}

	scan, err := scanBrokenProjectsPage(ctx, stores, req.Queue, bounds)
	if err != nil {
		return result, err
	}
	result.Projects = scan.projects
	if scan.hasMore {
		token, err := encodeBrokenProjectsPageToken(brokenProjectsPageToken{
			Version: brokenProjectsPageTokenVersion, Queue: req.Queue, LastProject: scan.last.Project,
		})
		if err != nil {
			return entity.ListBrokenProjectsResult{}, fmt.Errorf("encode broken project continuation: %w", err)
		}
		result.NextPageToken = token
	}

	c.logger.Debugw("queue broken projects listed", "queue", req.Queue, "project_count", len(result.Projects), "has_next_page", result.NextPageToken != "")
	return result, nil
}

type brokenProjectsPageScan struct {
	projects []entity.ProjectSummary
	last     entity.BrokenProject // Last inspected entry, even if skipped.
	hasMore  bool
}

func scanBrokenProjectsPage(ctx context.Context, stores storage.Storage, queue string, bounds storage.BrokenProjectRange) (brokenProjectsPageScan, error) {
	pageSize := bounds.Limit - 1
	scan := brokenProjectsPageScan{projects: make([]entity.ProjectSummary, 0, pageSize)}
	brokenProjects := stores.GetBrokenProjectStore()
	summaries := stores.GetProjectSummaryStore()
	inspected := 0
	for {
		if err := ctx.Err(); err != nil {
			return brokenProjectsPageScan{}, err
		}
		want := min(pageSize-len(scan.projects), maxBrokenProjectCandidates-inspected)
		bounds.Limit = want + 1
		batch, err := brokenProjects.List(ctx, bounds)
		if err != nil {
			return brokenProjectsPageScan{}, fmt.Errorf("list broken projects for queue %q: %w", queue, err)
		}
		for _, brokenProject := range batch[:min(len(batch), want)] {
			if err := ctx.Err(); err != nil {
				return brokenProjectsPageScan{}, err
			}
			summary, err := summaries.Get(ctx, brokenProject.Project)
			if err != nil {
				return brokenProjectsPageScan{}, fmt.Errorf("read broken project summary queue=%q project=%q: %w", queue, brokenProject.Project, err)
			}
			if summary.Project != brokenProject.Project {
				return brokenProjectsPageScan{}, fmt.Errorf("broken project disagrees with summary identity queue=%q project=%q", queue, brokenProject.Project)
			}
			if err := summary.Validate(); err != nil {
				return brokenProjectsPageScan{}, fmt.Errorf("invalid broken project summary queue=%q project=%q: %w", queue, brokenProject.Project, err)
			}
			if summary.Degree != entity.DegreeGreen && summary.FirstBrokenRequestID == brokenProject.FirstBrokenRequestID {
				scan.projects = append(scan.projects, summary)
			}
			scan.last = brokenProject
			inspected++
		}
		if len(batch) <= want {
			return scan, nil
		}
		if len(scan.projects) == pageSize || inspected == maxBrokenProjectCandidates {
			scan.hasMore = true
			return scan, nil
		}
		bounds.AfterProject = scan.last.Project
	}
}

func resolveBrokenProjectRange(req entity.ListBrokenProjectsRequest) (storage.BrokenProjectRange, error) {
	if req.PageSize < 0 || req.PageSize > maxListPageSize {
		return storage.BrokenProjectRange{}, fmt.Errorf("ListBrokenProjects page_size must be between 0 and %d: %w", maxListPageSize, ErrInvalidRequest)
	}
	pageSize := int(req.PageSize)
	if pageSize == 0 {
		pageSize = defaultListPageSize
	}
	bounds := storage.BrokenProjectRange{Limit: pageSize + 1}
	if req.PageToken != "" {
		token, err := decodeBrokenProjectsPageToken(req.PageToken)
		if err != nil {
			return storage.BrokenProjectRange{}, err
		}
		if token.Queue != req.Queue {
			return storage.BrokenProjectRange{}, fmt.Errorf("ListBrokenProjects page_token does not match the queue: %w", ErrInvalidRequest)
		}
		bounds.AfterProject = token.LastProject
	}
	return bounds, nil
}

func encodeBrokenProjectsPageToken(token brokenProjectsPageToken) (string, error) {
	contents, err := json.Marshal(token)
	if err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(contents), nil
}

func decodeBrokenProjectsPageToken(encoded string) (brokenProjectsPageToken, error) {
	contents, err := base64.RawURLEncoding.Strict().DecodeString(encoded)
	if err != nil {
		return brokenProjectsPageToken{}, fmt.Errorf("ListBrokenProjects invalid page_token encoding: %w", ErrInvalidRequest)
	}
	var token brokenProjectsPageToken
	if err := json.Unmarshal(contents, &token); err != nil {
		return brokenProjectsPageToken{}, fmt.Errorf("ListBrokenProjects invalid page_token contents: %w", ErrInvalidRequest)
	}
	if token.Version != brokenProjectsPageTokenVersion || token.Queue == "" || token.LastProject == "" {
		return brokenProjectsPageToken{}, fmt.Errorf("ListBrokenProjects invalid page_token fields: %w", ErrInvalidRequest)
	}
	if len(token.LastProject) > 1020 {
		return brokenProjectsPageToken{}, fmt.Errorf("ListBrokenProjects page_token key exceeds identifier limits: %w", ErrInvalidRequest)
	}
	return token, nil
}
