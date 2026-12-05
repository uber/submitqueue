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

// Package projecttrack applies retained project results in queue admission order.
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
	"github.com/uber/submitqueue/stovepipe/core/requestlog"
	"github.com/uber/submitqueue/stovepipe/entity"
	"github.com/uber/submitqueue/stovepipe/extension/storage"
	"go.uber.org/zap"
)

const (
	_projectBatchSize       = 200
	_analysisWaitMs   int64 = 30000
)

// Controller applies project results and checkpoints each bounded batch.
type Controller struct {
	logger        *zap.SugaredLogger
	scope         tally.Scope
	stores        storage.Factory
	topicKey      consumer.TopicKey
	consumerGroup string
	nowMs         func() int64
}

func NewController(logger *zap.SugaredLogger, scope tally.Scope, stores storage.Factory, topicKey consumer.TopicKey, consumerGroup string) *Controller {
	return &Controller{
		logger:        logger.Named("projecttrack_controller"),
		scope:         scope.SubScope("projecttrack_controller"),
		stores:        stores,
		topicKey:      topicKey,
		consumerGroup: consumerGroup,
		nowMs:         func() int64 { return time.Now().UnixMilli() },
	}
}

func (c *Controller) Process(ctx context.Context, delivery consumer.Delivery) (retErr error) {
	op := metrics.Begin(c.scope, "process", metrics.LongLatencyBuckets, metrics.TagsFromContext(ctx)...)
	defer func() { op.Complete(retErr) }()

	queue, requestID, err := trackingIdentity(delivery.Message())
	if err != nil {
		return err
	}

	store, err := c.stores.For(storage.Config{QueueName: queue})
	if err != nil {
		return fmt.Errorf("resolve project tracking storage: %w", err)
	}

	request, err := loader.ByID(ctx, requestID, store.GetRequestStore().Get, "tracked request")
	if err != nil {
		return err
	}
	if request.Queue != queue {
		return fmt.Errorf("tracked request belongs to another queue")
	}

	tracking := store.GetProjectTrackingStore()
	progress, err := tracking.Get(ctx)
	if err != nil && !errors.Is(err, storage.ErrNotFound) {
		return fmt.Errorf("read project tracking checkpoint: %w", err)
	}
	if err == nil {
		if err := progress.Validate(); err != nil {
			return err
		}

		order, err := id.Compare(request.ID, progress.RequestID)
		if err != nil {
			return err
		}
		if order < 0 {
			return nil
		}

		checkpointFinished := progress.Phase == entity.ProjectTrackingPhaseCompleted || progress.Phase == entity.ProjectTrackingPhaseAbandoned
		if order == 0 && checkpointFinished {
			return nil
		}
		if progress.Phase == entity.ProjectTrackingPhaseAbandoning || (order > 0 && !checkpointFinished) {
			delivery.Hold(_analysisWaitMs)
			return nil
		}
	}
	if !request.State.IsTerminal() {
		delivery.Hold(_analysisWaitMs)
		return nil
	}

	skipProjectResults := request.State == entity.RequestStateSuperseded || request.State == entity.RequestStateCancelled || request.TerminalBuildID == ""
	if !skipProjectResults {
		ready, err := projectAnalysisReady(ctx, store, request)
		if err != nil {
			return err
		}
		if !ready {
			delivery.Hold(_analysisWaitMs)
			return nil
		}
	}

	if progress.Version == 0 || progress.RequestID != request.ID {
		if progress.Version == math.MaxInt32 {
			return fmt.Errorf("project tracking version exhausted")
		}

		next := entity.ProjectTrackingState{RequestID: request.ID, Phase: entity.ProjectTrackingPhaseApplying, Version: progress.Version + 1}
		if progress.Version == 0 {
			err = tracking.Create(ctx, next)
		} else {
			err = tracking.Update(ctx, next, progress.Version, next.Version)
		}
		if err != nil {
			return fmt.Errorf("start project tracking: %w", err)
		}

		progress = next
	}

	if skipProjectResults {
		progress.Phase = entity.ProjectTrackingPhaseCompleted
		_, err = saveProgress(ctx, tracking, progress)
		return err
	}

	progress, err = c.applyBatch(ctx, store, request, progress)
	if err != nil {
		return err
	}
	if progress.Phase != entity.ProjectTrackingPhaseCompleted {
		delivery.Hold(0)
	}
	return nil
}

func trackingIdentity(msg entityqueue.Message) (string, string, error) {
	job := &stovepipemq.ProjectTrack{}
	if err := stovepipemq.Unmarshal(msg.Payload, job); err != nil {
		return "", "", fmt.Errorf("deserialize project tracking: %w", err)
	}
	if err := entityqueue.ValidatePayloadQueue(msg, job.GetQueueName()); err != nil {
		return "", "", fmt.Errorf("invalid project tracking identity: %w", err)
	}
	if err := id.Validate(job.GetRequestId()); err != nil {
		return "", "", err
	}
	if msg.PartitionKey != job.GetQueueName() {
		return "", "", fmt.Errorf("project tracking must be partitioned by queue")
	}
	return job.GetQueueName(), job.GetRequestId(), nil
}

func projectAnalysisReady(ctx context.Context, store storage.Storage, request entity.Request) (bool, error) {
	for _, event := range []entity.RequestEvent{entity.RequestEventProjectAnalysisCompleted, entity.RequestEventProjectAnalysisAbandoned} {
		suffix := request.TerminalBuildID
		if event == entity.RequestEventProjectAnalysisAbandoned {
			suffix = "projects"
		}

		key := requestlog.NewRequestEventLog(request, event, suffix, nil)
		_, err := store.GetRequestLogStore().Get(ctx, request.ID, key.ID)
		if errors.Is(err, storage.ErrNotFound) {
			continue
		}
		if err != nil {
			return false, fmt.Errorf("read project analysis readiness: %w", err)
		}
		if event == entity.RequestEventProjectAnalysisAbandoned {
			return false, fmt.Errorf("project analysis was abandoned")
		}
		return true, nil
	}
	return false, nil
}

func (c *Controller) applyBatch(ctx context.Context, store storage.Storage, request entity.Request, progress entity.ProjectTrackingState) (entity.ProjectTrackingState, error) {
	limit := _projectBatchSize
	if progress.CursorProject != "" {
		degree := entity.DegreeGreen
		if progress.Phase == entity.ProjectTrackingPhaseApplying {
			fact, err := store.GetValidationFactStore().Get(ctx, request.URI, progress.CursorProject)
			if err != nil {
				return progress, fmt.Errorf("read project cursor fact: %w", err)
			}
			if err := validateFact(request, fact); err != nil {
				return progress, err
			}

			degree = fact.Degree
		}
		var err error
		progress, err = c.applyProject(ctx, store, progress, progress.CursorProject, degree)
		if err != nil {
			return progress, err
		}
		limit--
	}

	count := 0
	switch progress.Phase {
	case entity.ProjectTrackingPhaseApplying:
		facts, err := store.GetValidationFactStore().ListProjects(ctx, request.URI, progress.CursorProject, limit)
		if err != nil {
			return progress, fmt.Errorf("list retained project facts: %w", err)
		}
		for _, fact := range facts {
			if err := validateFact(request, fact); err != nil {
				return progress, err
			}

			progress, err = c.applyProject(ctx, store, progress, fact.Project, fact.Degree)
			if err != nil {
				return progress, err
			}
		}

		count = len(facts)
	case entity.ProjectTrackingPhaseRecovering:
		entries, err := store.GetBrokenProjectStore().List(ctx, storage.BrokenProjectRange{AfterProject: progress.CursorProject, Limit: limit})
		if err != nil {
			return progress, fmt.Errorf("list broken projects: %w", err)
		}
		for _, entry := range entries {
			progress, err = c.applyProject(ctx, store, progress, entry.Project, entity.DegreeGreen)
			if err != nil {
				return progress, err
			}
		}

		count = len(entries)
	default:
		return progress, fmt.Errorf("project batch requires an active checkpoint")
	}
	if count == limit {
		return progress, nil
	}

	next := progress
	next.Phase = entity.ProjectTrackingPhaseCompleted
	if progress.Phase == entity.ProjectTrackingPhaseApplying && request.State == entity.RequestStateSucceeded {
		next.Phase = entity.ProjectTrackingPhaseRecovering
		next.CursorProject = ""
	}
	return saveProgress(ctx, store.GetProjectTrackingStore(), next)
}

func validateFact(request entity.Request, fact entity.ValidationFact) error {
	if fact.URI != request.URI || fact.RequestID != request.ID {
		return fmt.Errorf("project fact belongs to another request")
	}
	if fact.Project == "" || fact.CreatedAt <= 0 || math.IsNaN(fact.Degree) || fact.Degree < entity.DegreeGreen || fact.Degree > entity.DegreeBroken {
		return fmt.Errorf("invalid retained project fact")
	}
	return nil
}

func saveProgress(ctx context.Context, store storage.ProjectTrackingStore, next entity.ProjectTrackingState) (entity.ProjectTrackingState, error) {
	if next.Version == math.MaxInt32 {
		return next, fmt.Errorf("project tracking version exhausted")
	}

	newVersion := next.Version + 1
	if err := store.Update(ctx, next, next.Version, newVersion); err != nil {
		return next, fmt.Errorf("checkpoint project tracking: %w", err)
	}
	next.Version = newVersion
	return next, nil
}

func (c *Controller) Name() string                { return "projecttrack" }
func (c *Controller) TopicKey() consumer.TopicKey { return c.topicKey }
func (c *Controller) ConsumerGroup() string       { return c.consumerGroup }

var _ consumer.Controller = (*Controller)(nil)
