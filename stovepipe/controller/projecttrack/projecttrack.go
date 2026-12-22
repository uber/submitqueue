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
	"github.com/uber/submitqueue/stovepipe/core/requestlog"
	"github.com/uber/submitqueue/stovepipe/entity"
	"github.com/uber/submitqueue/stovepipe/extension/queueconfig"
	"github.com/uber/submitqueue/stovepipe/extension/storage"
	"go.uber.org/zap"
)

const _projectBatchSize = 200

// Controller applies project results and checkpoints each bounded batch.
type Controller struct {
	logger        *zap.SugaredLogger
	scope         tally.Scope
	stores        storage.Factory
	queueConfigs  queueconfig.Store
	topicKey      consumer.TopicKey
	consumerGroup string
	nowMs         func() int64
}

func NewController(
	logger *zap.SugaredLogger,
	scope tally.Scope,
	stores storage.Factory,
	queueConfigs queueconfig.Store,
	topicKey consumer.TopicKey,
	consumerGroup string,
) *Controller {
	return &Controller{
		logger:        logger.Named("projecttrack_controller"),
		scope:         scope.SubScope("projecttrack_controller"),
		stores:        stores,
		queueConfigs:  queueConfigs,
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
	if err := entity.ValidateRequestID(requestID); err != nil {
		return err
	}
	if message.PartitionKey != queue {
		return fmt.Errorf("project tracking must be partitioned by queue")
	}

	cfg, err := c.queueConfigs.Get(ctx, queue)
	if err != nil {
		return fmt.Errorf("load project tracking configuration: %w", err)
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

		order, err := entity.CompareRequestID(request.ID, checkpoint.RequestID)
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
			delivery.Hold(cfg.Stages.ProjectTrack.RecheckDelayMs)
			return nil
		}
	}
	if !request.State.IsTerminal() {
		delivery.Hold(cfg.Stages.ProjectTrack.RecheckDelayMs)
		return nil
	}

	var analysisCompletedAtMs int64
	newRequestPhase := entity.ProjectTrackingPhaseFinalized
	if request.State != entity.RequestStateCancelled && request.TerminalBuildID != "" {
		history := store.GetRequestLogStore()
		completion := requestlog.NewRequestEventLog(request, entity.RequestEventProjectAnalysisCompleted, request.TerminalBuildID, nil)
		analysis, err := history.Get(ctx, request.ID, completion.ID)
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

			delivery.Hold(cfg.Stages.ProjectTrack.RecheckDelayMs)
			return nil
		}
		analysisCompletedAtMs = analysis.TimestampMs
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
		c.logger.Debugw("tracking project results", "queue", queue, "request_id", entity.FormatRequestID(request.ID))
	}

	switch checkpoint.Phase {
	case entity.ProjectTrackingPhaseFinalized:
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
	} else if analysisCompletedAtMs > 0 {
		elapsed := max(time.UnixMilli(c.nowMs()).Sub(time.UnixMilli(analysisCompletedAtMs)), 0)
		metrics.NamedHistogram(c.scope, "process", "tracking_delay", metrics.LongLatencyBuckets,
			metrics.TagsFromContext(ctx)...).RecordDuration(elapsed)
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
		degree, stateSource := fact.Degree, entity.ProjectStateSourceFact
		// One retained observation must describe the request's final degree.
		if request.State == entity.RequestStateSucceeded && degree != entity.DegreeGreen {
			degree, stateSource = entity.DegreeGreen, entity.ProjectStateSourceRepositoryGreen
		}
		checkpoint, err = c.updateProjectState(ctx, store, checkpoint, fact.Project, degree, stateSource)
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
		stateSource := entity.ProjectStateSourceRepositoryGreen
		if request.State != entity.RequestStateSucceeded {
			stateSource = entity.ProjectStateSourceBaselineUnchanged
			fact, err := store.GetValidationFactStore().Get(ctx, request.URI, project)
			if err != nil && !errors.Is(err, storage.ErrNotFound) {
				return checkpoint, fmt.Errorf("read project recovery result: %w", err)
			}
			if err == nil && fact.Project == project {
				if err := validateProjectFact(request, fact); err != nil {
					return checkpoint, err
				}
				degree = fact.Degree
				stateSource = entity.ProjectStateSourceFact
			}
		}

		checkpoint, err = c.updateProjectState(ctx, store, checkpoint, project, degree, stateSource)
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

func validateProjectFact(request entity.Request, fact entity.ValidationFact) error {
	if fact.URI != request.URI || fact.RequestID != request.ID {
		return fmt.Errorf("project fact belongs to another request")
	}
	if fact.Project == "" || fact.CreatedAt <= 0 || math.IsNaN(fact.Degree) || fact.Degree < entity.DegreeGreen || fact.Degree > entity.DegreeBroken {
		return fmt.Errorf("invalid retained project fact")
	}
	return nil
}

func (c *Controller) Name() string                { return "projecttrack" }
func (c *Controller) TopicKey() consumer.TopicKey { return c.topicKey }
func (c *Controller) ConsumerGroup() string       { return c.consumerGroup }

var _ consumer.Controller = (*Controller)(nil)
