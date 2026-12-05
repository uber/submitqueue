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

package projecttrack

import (
	"context"
	"errors"
	"fmt"
	"math"

	"github.com/uber-go/tally"
	"github.com/uber/submitqueue/platform/base/id"
	"github.com/uber/submitqueue/platform/consumer"
	"github.com/uber/submitqueue/platform/metrics"
	"github.com/uber/submitqueue/stovepipe/core/loader"
	"github.com/uber/submitqueue/stovepipe/entity"
	"github.com/uber/submitqueue/stovepipe/extension/storage"
	"go.uber.org/zap"
)

// DLQController fences unfinished work before allowing the next request to advance.
// Its host must retry recovery failures without a retry limit.
type DLQController struct {
	controller *Controller
}

func NewDLQController(logger *zap.SugaredLogger, scope tally.Scope, stores storage.Factory, topicKey consumer.TopicKey, consumerGroup string) *DLQController {
	return &DLQController{controller: NewController(logger, scope, stores, topicKey, consumerGroup)}
}

func (c *DLQController) Process(ctx context.Context, delivery consumer.Delivery) error {
	queue, requestID, err := trackingIdentity(delivery.Message())
	if err != nil {
		c.controller.logger.Errorw("discarding malformed project tracking recovery", "error", err)
		return nil
	}

	store, err := c.controller.stores.For(storage.Config{QueueName: queue})
	if err != nil {
		c.controller.logger.Errorw("discarding project tracking recovery for unresolvable queue", "queue", queue, "error", err)
		return nil
	}

	request, err := loader.ByID(ctx, requestID, store.GetRequestStore().Get, "tracked request")
	if errors.Is(err, storage.ErrNotFound) {
		c.controller.logger.Errorw("discarding project tracking recovery for missing request", "queue", queue, "request_id", requestID)
		return nil
	}
	if err != nil {
		return err
	}
	if request.Queue != queue {
		c.controller.logger.Errorw("discarding project tracking recovery for another queue", "queue", queue, "request_id", requestID)
		return nil
	}

	progress, err := c.controller.abandonRequest(ctx, store, request)
	if err != nil {
		return err
	}
	if progress.Phase == entity.ProjectTrackingPhaseAbandoned {
		c.controller.logger.Errorw("project tracking abandoned; project state may be incomplete", "queue", queue, "request_id", progress.RequestID)
		metrics.NamedCounter(c.controller.scope, "dlq", "tracking_abandoned", 1, metrics.TagsFromContext(ctx)...)
		if progress.RequestID != requestID {
			delivery.Hold(0)
		}
	}
	return nil
}

func (c *Controller) abandonRequest(ctx context.Context, store storage.Storage, request entity.Request) (entity.ProjectTrackingState, error) {
	tracking := store.GetProjectTrackingStore()
	progress, err := tracking.Get(ctx)
	if err != nil && !errors.Is(err, storage.ErrNotFound) {
		return progress, fmt.Errorf("read project tracking recovery: %w", err)
	}
	if err == nil {
		if err := progress.Validate(); err != nil {
			return progress, err
		}

		order, err := id.Compare(request.ID, progress.RequestID)
		if err != nil {
			return progress, err
		}
		if order < 0 {
			return entity.ProjectTrackingState{}, nil
		}
		switch progress.Phase {
		case entity.ProjectTrackingPhaseCompleted, entity.ProjectTrackingPhaseAbandoned:
			if order == 0 {
				return progress, nil
			}

			progress = entity.ProjectTrackingState{Version: progress.Version}
		}
	}
	if progress.RequestID == "" {
		progress.RequestID = request.ID
	}
	progress.Phase = entity.ProjectTrackingPhaseAbandoning
	if progress.Version == 0 {
		progress.Version = 1
		err = tracking.Create(ctx, progress)
	} else {
		progress, err = saveProgress(ctx, tracking, progress)
	}
	if err != nil {
		return progress, fmt.Errorf("start project tracking abandonment: %w", err)
	}

	if progress.CursorProject != "" {
		source := request
		if progress.RequestID != request.ID {
			source, err = loader.ByID(ctx, progress.RequestID, store.GetRequestStore().Get, "recovery request")
			if err != nil {
				return progress, err
			}
			if source.Queue != request.Queue {
				return progress, fmt.Errorf("recovery request belongs to another queue")
			}
		}

		summaries := store.GetProjectSummaryStore()
		current, err := summaries.Get(ctx, progress.CursorProject)
		missing := errors.Is(err, storage.ErrNotFound)
		if err != nil && !missing {
			return progress, fmt.Errorf("read recovery project: %w", err)
		}
		if !missing {
			if err := current.Validate(); err != nil {
				return progress, err
			}
		} else {
			fact, err := store.GetValidationFactStore().Get(ctx, source.URI, progress.CursorProject)
			if err != nil && !errors.Is(err, storage.ErrNotFound) {
				return progress, fmt.Errorf("read recovery project fact: %w", err)
			}
			if err == nil {
				if err := validateFact(source, fact); err != nil {
					return progress, err
				}

				current = entity.ProjectSummary{Project: fact.Project, Degree: fact.Degree, RequestID: source.ID, ChangedAtMs: c.nowMs(), Version: 1}
				if !fact.IsGreen() {
					current.FirstBrokenRequestID, current.BrokenSinceMs = source.ID, current.ChangedAtMs
				}
			}
		}

		progress, err = saveProgress(ctx, tracking, progress)
		if err != nil {
			return progress, err
		}
		if missing && current.Version != 0 {
			err = summaries.Create(ctx, current)
			if errors.Is(err, storage.ErrAlreadyExists) {
				err = storage.ErrVersionMismatch
			}
		} else if !missing {
			if current.Version == math.MaxInt32 {
				return progress, fmt.Errorf("project summary version exhausted")
			}

			err = summaries.Update(ctx, current, current.Version, current.Version+1)
		}
		if err != nil {
			return progress, fmt.Errorf("fence project recovery cursor: %w", err)
		}
		if err := reconcileBrokenIndex(ctx, store, progress.CursorProject); err != nil {
			return progress, err
		}
	}
	progress.Phase = entity.ProjectTrackingPhaseAbandoned
	return saveProgress(ctx, tracking, progress)
}

func (c *DLQController) Name() string                { return string(c.controller.topicKey) }
func (c *DLQController) TopicKey() consumer.TopicKey { return c.controller.topicKey }
func (c *DLQController) ConsumerGroup() string       { return c.controller.consumerGroup }

var _ consumer.Controller = (*DLQController)(nil)
