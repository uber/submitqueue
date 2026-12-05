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
	_projectBatchSize          = 200
	_trackingWaitDelayMs int64 = 30000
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

func NewController(
	logger *zap.SugaredLogger,
	scope tally.Scope,
	stores storage.Factory,
	topicKey consumer.TopicKey,
	consumerGroup string,
) *Controller {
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

	message := delivery.Message()
	notification := &stovepipemq.ProjectTrack{}
	if err := stovepipemq.Unmarshal(message.Payload, notification); err != nil {
		return fmt.Errorf("deserialize project tracking: %w", err)
	}

	queue, requestID := notification.GetQueueName(), notification.GetRequestId()
	if err := entityqueue.ValidatePayloadQueue(message, queue); err != nil {
		return fmt.Errorf("invalid project tracking identity: %w", err)
	}
	if err := id.Validate(requestID); err != nil {
		return err
	}
	if message.PartitionKey != queue {
		return fmt.Errorf("project tracking must be partitioned by queue")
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

	checkpointStore := store.GetProjectTrackingStore()
	checkpoint, err := checkpointStore.Get(ctx)
	if err != nil && !errors.Is(err, storage.ErrNotFound) {
		return fmt.Errorf("read project tracking checkpoint: %w", err)
	}
	if err == nil {
		if err := checkpoint.Validate(); err != nil {
			return err
		}

		order, err := id.Compare(request.ID, checkpoint.RequestID)
		if err != nil {
			return err
		}
		if order < 0 {
			return nil
		}

		checkpointFinished := checkpoint.Phase == entity.ProjectTrackingPhaseFinalized || checkpoint.Phase == entity.ProjectTrackingPhaseAbandoned
		if order == 0 && checkpointFinished {
			return nil
		}
		if checkpoint.Phase == entity.ProjectTrackingPhaseAbandoning || (order > 0 && !checkpointFinished) {
			delivery.Hold(_trackingWaitDelayMs)
			return nil
		}
	}
	if !request.State.IsTerminal() {
		delivery.Hold(_trackingWaitDelayMs)
		return nil
	}

	newRequestPhase := entity.ProjectTrackingPhaseFinalized
	if request.State != entity.RequestStateCancelled && request.TerminalBuildID != "" {
		history := store.GetRequestLogStore()
		completion := requestlog.NewRequestEventLog(request, entity.RequestEventProjectAnalysisCompleted, request.TerminalBuildID, nil)
		_, err := history.Get(ctx, request.ID, completion.ID)
		if err != nil && !errors.Is(err, storage.ErrNotFound) {
			return fmt.Errorf("read project analysis completion: %w", err)
		}
		if errors.Is(err, storage.ErrNotFound) {
			abandonment := requestlog.NewRequestEventLog(request, entity.RequestEventProjectAnalysisAbandoned, "projects", nil)
			_, err := history.Get(ctx, request.ID, abandonment.ID)
			if err == nil {
				return fmt.Errorf("project analysis was abandoned")
			}
			if !errors.Is(err, storage.ErrNotFound) {
				return fmt.Errorf("read project analysis abandonment: %w", err)
			}

			delivery.Hold(_trackingWaitDelayMs)
			return nil
		}
		if request.State == entity.RequestStateSucceeded {
			newRequestPhase = entity.ProjectTrackingPhaseFinalizing
		}

		// Analysis can complete without recording project results.
		recorded := requestlog.NewRequestEventLog(request, entity.RequestEventProjectFactsRecorded, "all", nil)
		_, err = history.Get(ctx, request.ID, recorded.ID)
		if err != nil && !errors.Is(err, storage.ErrNotFound) {
			return fmt.Errorf("read recorded project results: %w", err)
		}
		if err == nil {
			newRequestPhase = entity.ProjectTrackingPhaseRefreshing
		}
	}

	if checkpoint.Version == 0 || checkpoint.RequestID != request.ID {
		if checkpoint.Version == math.MaxInt32 {
			return fmt.Errorf("project tracking version exhausted")
		}

		newCheckpoint := entity.ProjectTrackingState{
			RequestID: request.ID,
			Phase:     newRequestPhase,
			Version:   checkpoint.Version + 1,
		}
		if checkpoint.Version == 0 {
			err = checkpointStore.Create(ctx, newCheckpoint)
		} else {
			err = checkpointStore.Update(ctx, newCheckpoint, checkpoint.Version, newCheckpoint.Version)
		}
		if err != nil {
			return fmt.Errorf("start project tracking: %w", err)
		}

		checkpoint = newCheckpoint
		c.logger.Debugw("tracking project results", "queue", queue, "request_id", request.ID)
	}

	switch checkpoint.Phase {
	case entity.ProjectTrackingPhaseFinalized:
		return nil
	case entity.ProjectTrackingPhaseRefreshing:
		checkpoint, err = c.updateProjectSummaries(ctx, store, request, checkpoint)
	case entity.ProjectTrackingPhaseFinalizing:
		checkpoint, err = c.reconcileBrokenProjects(ctx, store, request, checkpoint)
	default:
		return fmt.Errorf("project tracking requires an active checkpoint")
	}
	if err != nil {
		return err
	}
	if checkpoint.Phase != entity.ProjectTrackingPhaseFinalized {
		delivery.Hold(0)
	}
	return nil
}

func (c *Controller) updateProjectSummaries(ctx context.Context, store storage.Storage, request entity.Request, checkpoint entity.ProjectTrackingState) (entity.ProjectTrackingState, error) {
	remaining := _projectBatchSize
	var facts []entity.ValidationFact
	if checkpoint.CursorProject != "" {
		fact, err := store.GetValidationFactStore().Get(ctx, request.URI, checkpoint.CursorProject)
		if err != nil {
			return checkpoint, fmt.Errorf("read project cursor fact: %w", err)
		}
		facts = append(facts, fact)
		remaining--
	}

	page, err := store.GetValidationFactStore().ListProjects(ctx, request.URI, checkpoint.CursorProject, remaining)
	if err != nil {
		return checkpoint, fmt.Errorf("list retained project facts: %w", err)
	}
	facts = append(facts, page...)
	for _, fact := range facts {
		if err := validateProjectFact(request, fact); err != nil {
			return checkpoint, err
		}
		checkpoint, err = c.updateProjectState(ctx, store, checkpoint, fact.Project, fact.Degree)
		if err != nil {
			return checkpoint, err
		}
	}
	if len(page) == remaining {
		return checkpoint, nil
	}

	checkpoint.Phase = entity.ProjectTrackingPhaseFinalized
	if request.State == entity.RequestStateSucceeded ||
		request.BuildStrategy == entity.BuildStrategyIncrementalSinceGreen {
		checkpoint.Phase = entity.ProjectTrackingPhaseFinalizing
		checkpoint.CursorProject = ""
	}
	return saveCheckpoint(ctx, store.GetProjectTrackingStore(), checkpoint)
}

func (c *Controller) reconcileBrokenProjects(ctx context.Context, store storage.Storage, request entity.Request, checkpoint entity.ProjectTrackingState) (entity.ProjectTrackingState, error) {
	if request.State != entity.RequestStateSucceeded &&
		request.BuildStrategy != entity.BuildStrategyIncrementalSinceGreen {
		return checkpoint, fmt.Errorf("absent-project recovery requires a green-baseline comparison")
	}

	remaining := _projectBatchSize
	var projects []string
	if checkpoint.CursorProject != "" {
		projects = append(projects, checkpoint.CursorProject)
		remaining--
	}
	entries, err := store.GetBrokenProjectStore().List(ctx, storage.BrokenProjectRange{AfterProject: checkpoint.CursorProject, Limit: remaining})
	if err != nil {
		return checkpoint, fmt.Errorf("list broken projects: %w", err)
	}
	for _, entry := range entries {
		projects = append(projects, entry.Project)
	}

	for _, project := range projects {
		degree := entity.DegreeGreen
		if request.State != entity.RequestStateSucceeded {
			fact, err := store.GetValidationFactStore().Get(ctx, request.URI, project)
			if err != nil && !errors.Is(err, storage.ErrNotFound) {
				return checkpoint, fmt.Errorf("read project recovery result: %w", err)
			}
			if err == nil {
				if err := validateProjectFact(request, fact); err != nil {
					return checkpoint, err
				}
				degree = fact.Degree
			}
		}

		checkpoint, err = c.updateProjectState(ctx, store, checkpoint, project, degree)
		if err != nil {
			return checkpoint, err
		}
	}
	if len(entries) == remaining {
		return checkpoint, nil
	}

	checkpoint.Phase = entity.ProjectTrackingPhaseFinalized
	return saveCheckpoint(ctx, store.GetProjectTrackingStore(), checkpoint)
}

func (c *Controller) updateProjectState(ctx context.Context, store storage.Storage, checkpoint entity.ProjectTrackingState, project string, degree float64) (entity.ProjectTrackingState, error) {
	if err := ctx.Err(); err != nil {
		return checkpoint, err
	}

	summaries := store.GetProjectSummaryStore()
	currentSummary, err := summaries.Get(ctx, project)
	summaryMissing := errors.Is(err, storage.ErrNotFound)
	if err != nil && !summaryMissing {
		return checkpoint, fmt.Errorf("read project summary: %w", err)
	}
	if !summaryMissing {
		if err := currentSummary.Validate(); err != nil {
			return checkpoint, err
		}

		order, err := id.Compare(checkpoint.RequestID, currentSummary.RequestID)
		if err != nil {
			return checkpoint, err
		}
		if order < 0 {
			return checkpoint, fmt.Errorf("project summary has a newer request: %w", storage.ErrVersionMismatch)
		}
	}

	nextCheckpoint := checkpoint
	nextCheckpoint.CursorProject = project
	// The post-read checkpoint fences paused writers before another worker can advance.
	nextCheckpoint, err = saveCheckpoint(ctx, store.GetProjectTrackingStore(), nextCheckpoint)
	if err != nil {
		return checkpoint, err
	}

	if summaryMissing && checkpoint.Phase == entity.ProjectTrackingPhaseFinalizing {
		return nextCheckpoint, updateBrokenProjectIndex(ctx, store, project)
	}
	if !summaryMissing && currentSummary.RequestID == checkpoint.RequestID && currentSummary.Degree == degree {
		return nextCheckpoint, updateBrokenProjectIndex(ctx, store, project)
	}
	if currentSummary.Version == math.MaxInt32 {
		return nextCheckpoint, fmt.Errorf("project summary version exhausted")
	}

	nextSummary := currentSummary
	nextSummary.Project = project
	nextSummary.RequestID = checkpoint.RequestID
	nextSummary.Degree = degree
	nextSummary.Version = currentSummary.Version + 1
	if summaryMissing || currentSummary.Degree != degree {
		nextSummary.ChangedAtMs = c.nowMs()
	}
	if degree == entity.DegreeGreen {
		nextSummary.FirstBrokenRequestID, nextSummary.BrokenSinceMs = "", 0
	} else if summaryMissing || currentSummary.Degree == entity.DegreeGreen {
		nextSummary.FirstBrokenRequestID, nextSummary.BrokenSinceMs = checkpoint.RequestID, nextSummary.ChangedAtMs
	}
	if summaryMissing {
		err = summaries.Create(ctx, nextSummary)
	} else {
		err = summaries.Update(ctx, nextSummary, currentSummary.Version, nextSummary.Version)
	}
	if errors.Is(err, storage.ErrAlreadyExists) {
		err = storage.ErrVersionMismatch
	}
	if err != nil {
		return nextCheckpoint, fmt.Errorf("update project summary: %w", err)
	}
	return nextCheckpoint, updateBrokenProjectIndex(ctx, store, project)
}

func updateBrokenProjectIndex(ctx context.Context, store storage.Storage, project string) error {
	summaryStore, indexStore := store.GetProjectSummaryStore(), store.GetBrokenProjectStore()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}

		summary, err := summaryStore.Get(ctx, project)
		summaryMissing := errors.Is(err, storage.ErrNotFound)
		if err != nil && !summaryMissing {
			return fmt.Errorf("read indexed project summary: %w", err)
		}
		if !summaryMissing {
			if err := summary.Validate(); err != nil {
				return err
			}
		}

		indexEntry, err := indexStore.Get(ctx, project)
		indexEntryMissing := errors.Is(err, storage.ErrNotFound)
		if err != nil && !indexEntryMissing {
			return fmt.Errorf("read broken project reference: %w", err)
		}
		switch {
		case summaryMissing:
			if indexEntryMissing {
				return nil
			}
			if _, err := indexStore.Delete(ctx, indexEntry); err != nil {
				return fmt.Errorf("remove orphaned broken project reference: %w", err)
			}
		case summary.Degree == entity.DegreeGreen:
			if indexEntryMissing {
				return nil
			}
			requestOrder, err := id.Compare(indexEntry.FirstBrokenRequestID, summary.RequestID)
			if err != nil {
				return err
			}
			if requestOrder > 0 {
				return nil
			}
			if _, err := indexStore.Delete(ctx, indexEntry); err != nil {
				return fmt.Errorf("remove broken project reference: %w", err)
			}
		case indexEntryMissing:
			desiredEntry := entity.BrokenProject{
				Project:              project,
				FirstBrokenRequestID: summary.FirstBrokenRequestID,
			}
			if err := indexStore.Create(ctx, desiredEntry); err != nil && !errors.Is(err, storage.ErrAlreadyExists) {
				return fmt.Errorf("create broken project reference: %w", err)
			}
		default:
			openingOrder, err := id.Compare(indexEntry.FirstBrokenRequestID, summary.FirstBrokenRequestID)
			if err != nil {
				return err
			}
			if openingOrder >= 0 {
				return nil
			}

			desiredEntry := entity.BrokenProject{
				Project:              project,
				FirstBrokenRequestID: summary.FirstBrokenRequestID,
			}
			if _, err := indexStore.Replace(ctx, desiredEntry, indexEntry.FirstBrokenRequestID); err != nil {
				return fmt.Errorf("replace broken project reference: %w", err)
			}
		}
	}
}

func validateProjectFact(request entity.Request, fact entity.ValidationFact) error {
	if fact.URI != request.URI || fact.RequestID != request.ID {
		return fmt.Errorf("project fact belongs to another request")
	}
	if fact.Project == "" || fact.CreatedAt <= 0 || math.IsNaN(fact.Degree) || fact.Degree < entity.DegreeGreen || fact.Degree > entity.DegreeBroken {
		return fmt.Errorf("invalid retained project fact")
	}
	return nil
}

func saveCheckpoint(ctx context.Context, store storage.ProjectTrackingStore, checkpoint entity.ProjectTrackingState) (entity.ProjectTrackingState, error) {
	if checkpoint.Version == math.MaxInt32 {
		return checkpoint, fmt.Errorf("project tracking version exhausted")
	}

	newVersion := checkpoint.Version + 1
	if err := store.Update(ctx, checkpoint, checkpoint.Version, newVersion); err != nil {
		return checkpoint, fmt.Errorf("checkpoint project tracking: %w", err)
	}
	checkpoint.Version = newVersion
	return checkpoint, nil
}

func (c *Controller) Name() string                { return "projecttrack" }
func (c *Controller) TopicKey() consumer.TopicKey { return c.topicKey }
func (c *Controller) ConsumerGroup() string       { return c.consumerGroup }

var _ consumer.Controller = (*Controller)(nil)
