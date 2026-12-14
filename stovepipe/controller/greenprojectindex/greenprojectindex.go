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

// Package greenprojectindex records ordered lookups from durable project facts.
package greenprojectindex

import (
	"context"
	"crypto/sha256"
	"fmt"
	"strconv"

	"github.com/uber-go/tally"
	"github.com/uber/submitqueue/platform/base/id"
	entityqueue "github.com/uber/submitqueue/platform/base/messagequeue"
	"github.com/uber/submitqueue/platform/consumer"
	"github.com/uber/submitqueue/platform/errs"
	"github.com/uber/submitqueue/platform/metrics"
	"github.com/uber/submitqueue/stovepipe/core/greenproject"
	stovepipemq "github.com/uber/submitqueue/stovepipe/core/messagequeue"
	"github.com/uber/submitqueue/stovepipe/core/requestlog"
	"github.com/uber/submitqueue/stovepipe/entity"
	"github.com/uber/submitqueue/stovepipe/extension/sourcecontrol"
	"github.com/uber/submitqueue/stovepipe/extension/storage"
)

const projectFactPageSize = 200

// Controller projects recorded greens without rerunning either analysis provider.
type Controller struct {
	scope         tally.Scope
	stores        storage.Factory
	sources       sourcecontrol.Factory
	materializer  requestlog.Materializer
	consumerGroup string
}

// NewController creates the independent green-project projection consumer.
func NewController(scope tally.Scope, stores storage.Factory, sources sourcecontrol.Factory, materializer requestlog.Materializer, consumerGroup string) *Controller {
	return &Controller{scope: scope.SubScope("greenprojectindex_controller"), stores: stores, sources: sources, materializer: materializer, consumerGroup: consumerGroup}
}

// Process indexes the request's retained project passes in bounded pages.
func (c *Controller) Process(ctx context.Context, delivery consumer.Delivery) (retErr error) {
	op := metrics.Begin(c.scope, "process", metrics.LongLatencyBuckets, metrics.TagsFromContext(ctx)...)
	defer func() { op.Complete(retErr) }()

	msg := delivery.Message()
	job := &stovepipemq.GreenProjectIndex{}
	if err := stovepipemq.Unmarshal(msg.Payload, job); err != nil {
		return fmt.Errorf("deserialize green project index request: %w", err)
	}
	if err := entityqueue.ValidatePayloadQueue(msg, job.GetQueueName()); err != nil {
		return fmt.Errorf("invalid green project index queue: %w", err)
	}
	requestID := job.GetRequestId()
	if err := id.Validate(requestID); err != nil {
		return fmt.Errorf("invalid green project index request ID: %w", err)
	}
	if msg.PartitionKey != requestID {
		return fmt.Errorf("green project index must be partitioned by request ID")
	}
	store, err := c.stores.For(storage.Config{QueueName: job.GetQueueName()})
	if err != nil {
		return errs.NewRetryableError(fmt.Errorf("resolve green project index storage: %w", err))
	}
	request, err := store.GetRequestStore().Get(ctx, requestID)
	if err != nil {
		if storage.IsNotFound(err) {
			return fmt.Errorf("green project index request %q is missing: %w", requestID, err)
		}
		return errs.NewRetryableError(fmt.Errorf("load green project index request %q: %w", requestID, err))
	}
	if request.Queue != job.GetQueueName() || request.ID != requestID || request.URI == "" ||
		(request.State != entity.RequestStateSucceeded && request.State != entity.RequestStateFailed) {
		return fmt.Errorf("invalid project index snapshot for request %q", requestID)
	}
	result, err := c.indexRequestGreenFacts(ctx, store, request)
	if err != nil {
		return err
	}
	if err := c.materializer.PersistLog(ctx, store, greenProjectIndexFinishedLog(request, result)); err != nil {
		return errs.NewRetryableError(fmt.Errorf("retain green project index outcome for request %q: %w", request.ID, err))
	}
	return nil
}

type greenIndexResult struct {
	outcome      entity.GreenProjectIndexOutcome
	lineage      string
	coveredCount int
}

func greenProjectIndexFinishedLog(request entity.Request, result greenIndexResult) entity.RequestLog {
	occurrence := string(result.outcome)
	metadata := map[string]string{requestlog.MetadataKeyGreenProjectIndexOutcome: occurrence}
	if result.outcome == entity.GreenProjectIndexOutcomeIndexed {
		// Bound the event ID even for a maximal opaque lineage token.
		occurrence = fmt.Sprintf("indexed/%x", sha256.Sum256([]byte(result.lineage)))
		metadata[requestlog.MetadataKeyGreenProjectIndexLineage] = result.lineage
		metadata[requestlog.MetadataKeyGreenProjectIndexCoveredCount] = strconv.Itoa(result.coveredCount)
	}
	return requestlog.NewRequestEventLog(request, entity.RequestEventGreenProjectIndexFinished, occurrence, metadata)
}

func (c *Controller) indexRequestGreenFacts(ctx context.Context, store storage.Storage, request entity.Request) (greenIndexResult, error) {
	facts := store.GetValidationFactStore()
	var position sourcecontrol.TrunkPosition
	var coveredCount int
	for afterProject := ""; ; {
		page, err := facts.ListProjects(ctx, request.URI, afterProject, projectFactPageSize)
		if err != nil {
			return greenIndexResult{}, errs.NewRetryableError(fmt.Errorf("list project facts for request %q: %w", request.ID, err))
		}
		var projects []string
		for _, fact := range page {
			if fact.RequestID == request.ID && fact.IsGreen() {
				projects = append(projects, fact.Project)
			}
		}
		if len(projects) > 0 {
			if position == (sourcecontrol.TrunkPosition{}) {
				source, err := c.sources.For(sourcecontrol.Config{QueueName: request.Queue})
				if err != nil {
					return greenIndexResult{}, errs.NewRetryableDependencyError(fmt.Errorf("resolve green project index source control: %w", err))
				}
				position, err = greenproject.LocateTrunkChange(ctx, source, request.URI)
				switch {
				case sourcecontrol.IsNotFound(err):
					// Off-trunk facts are still available by exact commit URI.
					return greenIndexResult{outcome: entity.GreenProjectIndexOutcomeOffTrunk}, nil
				case err != nil:
					// Retry everything else with the message retained. That includes
					// ErrTrunkPositionUnavailable (position-map lag is never off-trunk)
					// and ErrInvalidTrunkPosition (a provider contract violation that a
					// deploy fixes; dropping it would leave no durable trace).
					return greenIndexResult{}, errs.NewRetryableDependencyError(err)
				}
			}
			if err := store.GetGreenProjectStore().CreateForChange(ctx, position.Lineage, position.Position, request.URI, projects); err != nil {
				return greenIndexResult{}, errs.NewRetryableError(fmt.Errorf("index green project facts for request %q: %w", request.ID, err))
			}
			coveredCount += len(projects)
		}
		if len(page) < projectFactPageSize {
			break
		}
		afterProject = page[len(page)-1].Project
	}
	if coveredCount == 0 {
		return greenIndexResult{outcome: entity.GreenProjectIndexOutcomeNoGreenFacts}, nil
	}
	return greenIndexResult{outcome: entity.GreenProjectIndexOutcomeIndexed, lineage: position.Lineage, coveredCount: coveredCount}, nil
}

func (*Controller) Name() string                { return string(stovepipemq.TopicKeyGreenProjectIndex) }
func (*Controller) TopicKey() consumer.TopicKey { return stovepipemq.TopicKeyGreenProjectIndex }
func (c *Controller) ConsumerGroup() string     { return c.consumerGroup }

var _ consumer.Controller = (*Controller)(nil)
