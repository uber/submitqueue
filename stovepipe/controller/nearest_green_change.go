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

	"github.com/uber-go/tally"
	"github.com/uber/submitqueue/platform/base/id"
	"github.com/uber/submitqueue/platform/metrics"
	"github.com/uber/submitqueue/stovepipe/core/greenproject"
	"github.com/uber/submitqueue/stovepipe/entity"
	"github.com/uber/submitqueue/stovepipe/extension/sourcecontrol"
	"github.com/uber/submitqueue/stovepipe/extension/storage"
	"go.uber.org/zap"
)

// NearestGreenChangeController finds a recorded green project result on trunk.
type NearestGreenChangeController interface {
	GetNearestGreenChange(ctx context.Context, req entity.NearestGreenChangeRequest) (entity.NearestGreenChangeResult, error)
}

type nearestGreenChangeController struct {
	logger           *zap.SugaredLogger
	scope            tally.Scope
	stores           storage.Factory
	sources          sourcecontrol.Factory
	configuredQueues map[string]struct{}
}

// NewNearestGreenChangeController constructs the project green lookup.
func NewNearestGreenChangeController(logger *zap.SugaredLogger, scope tally.Scope, stores storage.Factory, sources sourcecontrol.Factory, configuredQueues []string) NearestGreenChangeController {
	queues := make(map[string]struct{}, len(configuredQueues))
	for _, queue := range configuredQueues {
		queues[queue] = struct{}{}
	}
	return &nearestGreenChangeController{logger: logger, scope: scope, stores: stores, sources: sources, configuredQueues: queues}
}

func (c *nearestGreenChangeController) GetNearestGreenChange(ctx context.Context, req entity.NearestGreenChangeRequest) (result entity.NearestGreenChangeResult, retErr error) {
	op := metrics.Begin(c.scope, "nearest_green_change", metrics.StorageLatencyBuckets, metrics.TagsFromContext(ctx)...)
	defer func() {
		op.Complete(retErr)
		if retErr != nil && !IsInvalidRequest(retErr) && !sourcecontrol.IsNotFound(retErr) && !sourcecontrol.IsTrunkPositionUnavailable(retErr) &&
			!errors.Is(retErr, context.Canceled) && !errors.Is(retErr, context.DeadlineExceeded) {
			c.logger.Errorw("nearest green change lookup failed", "queue", req.Queue,
				"change_uri", req.ChangeURI, "project", req.Project, "error", retErr)
		}
	}()

	if err := validateHistoryIdentifier("queue", req.Queue); err != nil {
		return result, err
	}
	if err := validateHistoryIdentifier("change URI", req.ChangeURI); err != nil {
		return result, err
	}
	if err := validateHistoryIdentifier("project", req.Project); err != nil {
		return result, err
	}
	if _, ok := c.configuredQueues[req.Queue]; !ok {
		return result, fmt.Errorf("queue %q is not configured: %w", req.Queue, sourcecontrol.ErrNotFound)
	}
	source, err := c.sources.For(sourcecontrol.Config{QueueName: req.Queue})
	if err != nil {
		return result, fmt.Errorf("resolve source control for queue %q: %w", req.Queue, err)
	}
	position, err := greenproject.LocateTrunkChange(ctx, source, req.ChangeURI)
	if err != nil {
		return result, err
	}
	store, err := c.stores.For(storage.Config{QueueName: req.Queue})
	if err != nil {
		return result, fmt.Errorf("resolve green project storage for queue %q: %w", req.Queue, err)
	}
	uri, err := store.GetGreenProjectStore().FindAtOrAfter(ctx, position.Lineage, req.Project, position.Position)
	if err != nil || uri == "" {
		return result, err
	}
	fact, err := store.GetValidationFactStore().Get(ctx, uri, req.Project)
	if err != nil {
		return result, fmt.Errorf("load projected green fact for change %q and project %q: %w", uri, req.Project, err)
	}
	if fact.URI != uri || fact.Project != req.Project || !fact.IsGreen() || id.Validate(fact.RequestID) != nil {
		return result, fmt.Errorf("projected green disagrees with the validation fact for change %q and project %q", uri, req.Project)
	}
	return entity.NearestGreenChangeResult{ChangeURI: uri, RequestID: fact.RequestID}, nil
}
