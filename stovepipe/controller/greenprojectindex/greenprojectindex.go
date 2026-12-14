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
	"errors"
	"fmt"

	"github.com/uber-go/tally"
	"github.com/uber/submitqueue/platform/base/id"
	entityqueue "github.com/uber/submitqueue/platform/base/messagequeue"
	"github.com/uber/submitqueue/platform/consumer"
	"github.com/uber/submitqueue/platform/errs"
	"github.com/uber/submitqueue/platform/metrics"
	"github.com/uber/submitqueue/stovepipe/core/greenproject"
	stovepipemq "github.com/uber/submitqueue/stovepipe/core/messagequeue"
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
	consumerGroup string
}

// NewController creates the independent green-project projection consumer.
func NewController(scope tally.Scope, stores storage.Factory, sources sourcecontrol.Factory, consumerGroup string) *Controller {
	return &Controller{scope: scope.SubScope("greenprojectindex_controller"), stores: stores, sources: sources, consumerGroup: consumerGroup}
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
	return c.indexRequestGreenFacts(ctx, store, request)
}

func (c *Controller) indexRequestGreenFacts(ctx context.Context, store storage.Storage, request entity.Request) error {
	facts := store.GetValidationFactStore()
	var position sourcecontrol.TrunkPosition
	for afterProject := ""; ; {
		page, err := facts.ListProjects(ctx, request.URI, afterProject, projectFactPageSize)
		if err != nil {
			return errs.NewRetryableError(fmt.Errorf("list project facts for request %q: %w", request.ID, err))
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
					return errs.NewRetryableDependencyError(fmt.Errorf("resolve green project index source control: %w", err))
				}
				position, err = greenproject.LocateTrunkCommit(ctx, source, request.URI)
				switch {
				case sourcecontrol.IsNotFound(err):
					// Off-trunk facts are still available by exact commit URI.
					return nil
				case errors.Is(err, greenproject.ErrInvalidTrunkPosition):
					return err
				case err != nil:
					return errs.NewRetryableDependencyError(err)
				}
			}
			if err := store.GetGreenProjectStore().CreateForCommit(ctx, position.Lineage, position.Position, request.URI, projects); err != nil {
				return errs.NewRetryableError(fmt.Errorf("index green project facts for request %q: %w", request.ID, err))
			}
		}
		if len(page) < projectFactPageSize {
			return nil
		}
		afterProject = page[len(page)-1].Project
	}
}

func (*Controller) Name() string                { return string(stovepipemq.TopicKeyGreenProjectIndex) }
func (*Controller) TopicKey() consumer.TopicKey { return stovepipemq.TopicKeyGreenProjectIndex }
func (c *Controller) ConsumerGroup() string     { return c.consumerGroup }

var _ consumer.Controller = (*Controller)(nil)
