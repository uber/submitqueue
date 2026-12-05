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
	"time"

	"github.com/uber-go/tally"
	"github.com/uber/submitqueue/platform/base/id"
	entityqueue "github.com/uber/submitqueue/platform/base/messagequeue"
	"github.com/uber/submitqueue/platform/consumer"
	"github.com/uber/submitqueue/platform/metrics"
	"github.com/uber/submitqueue/stovepipe/core/loader"
	stovepipemq "github.com/uber/submitqueue/stovepipe/core/messagequeue"
	"github.com/uber/submitqueue/stovepipe/entity"
	"github.com/uber/submitqueue/stovepipe/extension/storage"
	"go.uber.org/zap"
)

// DLQController fences unfinished work before allowing the next request to advance.
type DLQController struct {
	logger        *zap.SugaredLogger
	scope         tally.Scope
	stores        storage.Factory
	topicKey      consumer.TopicKey
	consumerGroup string
	nowMs         func() int64
}

func NewDLQController(
	logger *zap.SugaredLogger,
	scope tally.Scope,
	stores storage.Factory,
	topicKey consumer.TopicKey,
	consumerGroup string,
) *DLQController {
	return &DLQController{
		logger:        logger.Named("projecttrack_controller"),
		scope:         scope.SubScope("projecttrack_controller"),
		stores:        stores,
		topicKey:      topicKey,
		consumerGroup: consumerGroup,
		nowMs:         func() int64 { return time.Now().UnixMilli() },
	}
}

func (c *DLQController) Process(ctx context.Context, delivery consumer.Delivery) error {
	message := delivery.Message()
	notification := &stovepipemq.ProjectTrack{}
	if err := stovepipemq.Unmarshal(message.Payload, notification); err != nil {
		c.logger.Errorw("discarding malformed project tracking recovery", "error", err)
		return nil
	}

	queue, requestID := notification.GetQueueName(), notification.GetRequestId()
	if err := entityqueue.ValidatePayloadQueue(message, queue); err != nil {
		c.logger.Errorw("discarding project tracking recovery with invalid queue identity", "error", err)
		return nil
	}
	if err := id.Validate(requestID); err != nil {
		c.logger.Errorw("discarding project tracking recovery with invalid request ID", "error", err)
		return nil
	}
	if message.PartitionKey != queue {
		c.logger.Errorw("discarding project tracking recovery from the wrong partition", "queue", queue, "partition", message.PartitionKey)
		return nil
	}

	store, err := c.stores.For(storage.Config{QueueName: queue})
	if err != nil {
		c.logger.Errorw("discarding project tracking recovery for unresolvable queue", "queue", queue, "error", err)
		return nil
	}

	request, err := loader.ByID(ctx, requestID, store.GetRequestStore().Get, "tracked request")
	if errors.Is(err, storage.ErrNotFound) {
		c.logger.Errorw("discarding project tracking recovery for missing request", "queue", queue, "request_id", requestID)
		return nil
	}
	if err != nil {
		return err
	}
	if request.Queue != queue {
		c.logger.Errorw("discarding project tracking recovery for another queue", "queue", queue, "request_id", requestID)
		return nil
	}

	checkpoint, err := c.abandonRequest(ctx, store, request)
	if err != nil {
		return err
	}
	if checkpoint.Phase == entity.ProjectTrackingPhaseAbandoned {
		c.logger.Errorw("project tracking abandoned; project state may be incomplete", "queue", queue, "request_id", checkpoint.RequestID)
		metrics.NamedCounter(c.scope, "dlq", "tracking_abandoned", 1, metrics.TagsFromContext(ctx)...)
		if checkpoint.RequestID != requestID {
			delivery.Hold(0)
		}
	}
	return nil
}

func (c *DLQController) abandonRequest(ctx context.Context, store storage.Storage, request entity.Request) (entity.ProjectTrackingState, error) {
	checkpointStore := store.GetProjectTrackingStore()
	checkpoint, err := checkpointStore.Get(ctx)
	if err != nil && !errors.Is(err, storage.ErrNotFound) {
		return checkpoint, fmt.Errorf("read project tracking recovery: %w", err)
	}
	if err == nil {
		if err := checkpoint.Validate(); err != nil {
			return checkpoint, err
		}

		order, err := id.Compare(request.ID, checkpoint.RequestID)
		if err != nil {
			return checkpoint, err
		}
		if order < 0 {
			return entity.ProjectTrackingState{}, nil
		}
		switch checkpoint.Phase {
		case entity.ProjectTrackingPhaseFinalized, entity.ProjectTrackingPhaseAbandoned:
			if order == 0 {
				return checkpoint, nil
			}

			checkpoint = entity.ProjectTrackingState{Version: checkpoint.Version}
		}
	}
	if checkpoint.RequestID == "" {
		checkpoint.RequestID = request.ID
	}
	checkpoint.Phase = entity.ProjectTrackingPhaseAbandoning
	if checkpoint.Version == 0 {
		checkpoint.Version = 1
		err = checkpointStore.Create(ctx, checkpoint)
	} else {
		checkpoint, err = saveCheckpoint(ctx, checkpointStore, checkpoint)
	}
	if err != nil {
		return checkpoint, fmt.Errorf("start project tracking abandonment: %w", err)
	}

	if checkpoint.CursorProject != "" {
		source := request
		if checkpoint.RequestID != request.ID {
			source, err = loader.ByID(ctx, checkpoint.RequestID, store.GetRequestStore().Get, "recovery request")
			if err != nil {
				return checkpoint, err
			}
			if source.Queue != request.Queue {
				return checkpoint, fmt.Errorf("recovery request belongs to another queue")
			}
		}

		summaries := store.GetProjectSummaryStore()
		current, err := summaries.Get(ctx, checkpoint.CursorProject)
		missing := errors.Is(err, storage.ErrNotFound)
		if err != nil && !missing {
			return checkpoint, fmt.Errorf("read recovery project: %w", err)
		}
		if !missing {
			if err := current.Validate(); err != nil {
				return checkpoint, err
			}
		} else {
			fact, err := store.GetValidationFactStore().Get(ctx, source.URI, checkpoint.CursorProject)
			if err != nil && !errors.Is(err, storage.ErrNotFound) {
				return checkpoint, fmt.Errorf("read recovery project fact: %w", err)
			}
			if err == nil {
				if err := validateProjectFact(source, fact); err != nil {
					return checkpoint, err
				}

				current = entity.ProjectSummary{
					Project:     fact.Project,
					Degree:      fact.Degree,
					RequestID:   source.ID,
					ChangedAtMs: c.nowMs(),
					Version:     1,
				}
				if !fact.IsGreen() {
					current.FirstBrokenRequestID, current.BrokenSinceMs = source.ID, current.ChangedAtMs
				}
			}
		}

		checkpoint, err = saveCheckpoint(ctx, checkpointStore, checkpoint)
		if err != nil {
			return checkpoint, err
		}
		if missing && current.Version != 0 {
			err = summaries.Create(ctx, current)
			if errors.Is(err, storage.ErrAlreadyExists) {
				err = storage.ErrVersionMismatch
			}
		} else if !missing {
			if current.Version == math.MaxInt32 {
				return checkpoint, fmt.Errorf("project summary version exhausted")
			}

			err = summaries.Update(ctx, current, current.Version, current.Version+1)
		}
		if err != nil {
			return checkpoint, fmt.Errorf("fence project recovery cursor: %w", err)
		}
		if err := updateBrokenProjectIndex(ctx, store, checkpoint.CursorProject); err != nil {
			return checkpoint, err
		}
	}
	checkpoint.Phase = entity.ProjectTrackingPhaseAbandoned
	return saveCheckpoint(ctx, checkpointStore, checkpoint)
}

func (c *DLQController) Name() string                { return string(c.topicKey) }
func (c *DLQController) TopicKey() consumer.TopicKey { return c.topicKey }
func (c *DLQController) ConsumerGroup() string       { return c.consumerGroup }

var _ consumer.Controller = (*DLQController)(nil)
