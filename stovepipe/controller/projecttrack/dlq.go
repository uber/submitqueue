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
	if err := entity.ValidateRequestID(requestID); err != nil {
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
		c.logger.Errorw("discarding project tracking recovery for missing request", "queue", queue, "request_id", entity.FormatRequestID(requestID))
		return nil
	}
	if err != nil {
		return err
	}
	if request.Queue != queue {
		c.logger.Errorw("discarding project tracking recovery for another queue", "queue", queue, "request_id", entity.FormatRequestID(requestID))
		return nil
	}

	checkpoint, err := c.abandonRequest(ctx, store, request)
	if err != nil {
		return err
	}
	if checkpoint.Phase == entity.ProjectTrackingPhaseAbandoned {
		c.logger.Errorw("project tracking abandoned; project state may be incomplete", "queue", queue, "request_id", entity.FormatRequestID(checkpoint.RequestID))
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

		order, err := entity.CompareRequestID(request.ID, checkpoint.RequestID)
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
	if checkpoint.RequestID == 0 {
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
		checkpoint, err = c.reconcileCursorProject(ctx, store, request, checkpoint)
		if err != nil {
			return checkpoint, err
		}
	}
	checkpoint.Phase = entity.ProjectTrackingPhaseAbandoned
	return saveCheckpoint(ctx, checkpointStore, checkpoint)
}

func (c *DLQController) reconcileCursorProject(ctx context.Context, store storage.Storage, recoveryRequest entity.Request, checkpoint entity.ProjectTrackingState) (entity.ProjectTrackingState, error) {
	if checkpoint.RequestID != recoveryRequest.ID {
		request, err := loader.ByID(ctx, checkpoint.RequestID, store.GetRequestStore().Get, "recovery request")
		if err != nil {
			return checkpoint, err
		}
		if request.Queue != recoveryRequest.Queue {
			return checkpoint, fmt.Errorf("recovery request belongs to another queue")
		}
		recoveryRequest = request
	}

	summaries := store.GetProjectSummaryStore()
	currentSummary, err := summaries.Get(ctx, checkpoint.CursorProject)
	summaryMissing := errors.Is(err, storage.ErrNotFound)
	if err != nil && !summaryMissing {
		return checkpoint, fmt.Errorf("read recovery project: %w", err)
	}
	if !summaryMissing {
		if err := currentSummary.Validate(); err != nil {
			return checkpoint, err
		}
		order, err := entity.CompareRequestID(recoveryRequest.ID, currentSummary.RequestID)
		if err != nil {
			return checkpoint, err
		}
		if order < 0 {
			return checkpoint, fmt.Errorf("recovery summary has a newer request: %w", storage.ErrVersionMismatch)
		}
	}
	if currentSummary.Version == math.MaxInt32 {
		return checkpoint, fmt.Errorf("project summary version exhausted")
	}
	logs := store.GetProjectLogStore()
	observation, err := logs.Get(ctx, checkpoint.CursorProject, recoveryRequest.ID)
	observationMissing := errors.Is(err, storage.ErrNotFound)
	if err != nil && !observationMissing {
		return checkpoint, fmt.Errorf("read recovery project observation: %w", err)
	}
	if !observationMissing {
		if observation.Project != checkpoint.CursorProject || observation.RequestID != recoveryRequest.ID {
			return checkpoint, fmt.Errorf("recovery project observation has a different identity")
		}
		if err := observation.Validate(); err != nil {
			return checkpoint, err
		}
	} else {
		fact, factErr := store.GetValidationFactStore().Get(ctx, recoveryRequest.URI, checkpoint.CursorProject)
		if factErr != nil && !errors.Is(factErr, storage.ErrNotFound) {
			return checkpoint, fmt.Errorf("read recovery project fact: %w", factErr)
		}
		hasExactProjectFact := factErr == nil && fact.Project == checkpoint.CursorProject
		degree, stateSource := currentSummary.Degree, entity.ProjectStateSourceFact
		switch {
		case hasExactProjectFact:
			if err := validateProjectFact(recoveryRequest, fact); err != nil {
				return checkpoint, err
			}
			degree = fact.Degree
			if recoveryRequest.State == entity.RequestStateSucceeded && degree != entity.DegreeGreen {
				degree, stateSource = entity.DegreeGreen, entity.ProjectStateSourceRepositoryGreen
			}
		case summaryMissing:
		case recoveryRequest.State == entity.RequestStateSucceeded:
			degree, stateSource = entity.DegreeGreen, entity.ProjectStateSourceRepositoryGreen
		case recoveryRequest.BuildStrategy == entity.BuildStrategyIncrementalSinceGreen:
			degree, stateSource = entity.DegreeGreen, entity.ProjectStateSourceBaselineUnchanged
		case currentSummary.RequestID != recoveryRequest.ID:
			return checkpoint, fmt.Errorf("missing recovery project fact: %w", storage.ErrNotFound)
		}
		if !summaryMissing || hasExactProjectFact {
			observation = newProjectLog(currentSummary, recoveryRequest.ID, checkpoint.CursorProject, degree, stateSource, c.nowMs())
		}
	}

	checkpoint, err = saveCheckpoint(ctx, store.GetProjectTrackingStore(), checkpoint)
	if err != nil {
		return checkpoint, err
	}
	if observation.Project != "" {
		if observationMissing {
			observation, err = retainProjectLog(ctx, logs, observation)
			if err != nil {
				return checkpoint, err
			}
		}
		if err := materializeProjectLogByAcceptance(ctx, store, observation); err != nil {
			return checkpoint, err
		}
		next := projectSummaryFromLog(currentSummary, observation)
		if summaryMissing {
			err = summaries.Create(ctx, next)
			if errors.Is(err, storage.ErrAlreadyExists) {
				err = storage.ErrVersionMismatch
			}
		} else {
			err = summaries.Update(ctx, next, currentSummary.Version, next.Version)
		}
		if err != nil {
			return checkpoint, fmt.Errorf("fence project recovery cursor: %w", err)
		}
		recordProjectTransition(ctx, c.scope, currentSummary, next, observation.StateSource)
	}
	return checkpoint, updateBrokenProjectIndex(ctx, store, checkpoint.CursorProject)
}

func (c *DLQController) Name() string                { return string(c.topicKey) }
func (c *DLQController) TopicKey() consumer.TopicKey { return c.topicKey }
func (c *DLQController) ConsumerGroup() string       { return c.consumerGroup }

var _ consumer.Controller = (*DLQController)(nil)
