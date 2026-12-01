// Copyright (c) 2025 Uber Technologies, Inc.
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

// Package merge consumes committing merge requests from Runway's merge queue. A
// request asks Runway to apply an ordered sequence of merge steps onto the merge
// target and commit the result.
//
// The controller obtains a Merger for the request's merge target, calls Merge,
// and publishes the MergeResult (with the produced revisions) to the merge-signal
// queue. A merge conflict is an expected outcome (ack + publish FAILED result),
// not an infrastructure error.
package merge

import (
	"context"
	"errors"
	"fmt"

	"github.com/uber-go/tally"
	runwaymq "github.com/uber/submitqueue/api/runway/messagequeue"
	runwaypb "github.com/uber/submitqueue/api/runway/messagequeue/protopb"
	entityqueue "github.com/uber/submitqueue/platform/base/messagequeue"
	"github.com/uber/submitqueue/platform/consumer"
	"github.com/uber/submitqueue/platform/metrics"
	"github.com/uber/submitqueue/platform/publish"
	"github.com/uber/submitqueue/runway/extension/merger"
	"go.uber.org/zap"
)

// Verify Controller implements consumer.Controller interface at compile time.
var _ consumer.Controller = (*Controller)(nil)

// Controller handles merge queue messages.
type Controller struct {
	logger        *zap.SugaredLogger
	metricsScope  tally.Scope
	mergerFactory merger.Factory
	registry      consumer.TopicRegistry
	topicKey      consumer.TopicKey
	consumerGroup string
}

// Params are the parameters for creating a new merge controller.
type Params struct {
	TopicKey      consumer.TopicKey
	ConsumerGroup string

	MergerFactory merger.Factory
	Registry      consumer.TopicRegistry

	Scope  tally.Scope
	Logger *zap.SugaredLogger
}

// NewController creates a new merge controller for the runway service.
func NewController(p Params) *Controller {
	return &Controller{
		logger:        p.Logger.Named("merge_controller"),
		metricsScope:  p.Scope.SubScope("merge_controller"),
		mergerFactory: p.MergerFactory,
		registry:      p.Registry,
		topicKey:      p.TopicKey,
		consumerGroup: p.ConsumerGroup,
	}
}

// Process deserializes the merge request, performs the committing merge, and
// publishes the result. Returns nil to ack, or an error to nack.
func (c *Controller) Process(ctx context.Context, delivery consumer.Delivery) error {
	const opName = "process"

	msg := delivery.Message()

	request := &runwaymq.MergeRequest{}
	if err := runwaymq.Unmarshal(msg.Payload, request); err != nil {
		metrics.NamedCounter(c.metricsScope, opName, "deserialize_errors", 1)
		return fmt.Errorf("failed to deserialize merge request: %w", err)
	}
	if err := entityqueue.ValidatePayloadQueue(msg, request.GetQueueName()); err != nil {
		return fmt.Errorf("invalid message identity: %w", err)
	}

	c.logger.Debugw("received merge request",
		"id", request.Id,
		"queue_name", request.QueueName,
		"step_count", len(request.Steps),
		"attempt", delivery.Attempt(),
		"partition_key", msg.PartitionKey,
	)

	m, err := c.mergerFactory.For(merger.Config{QueueName: request.GetQueueName()})
	if err != nil {
		metrics.NamedCounter(c.metricsScope, opName, "factory_errors", 1)
		return fmt.Errorf("failed to create merger for queue %s: %w", request.GetQueueName(), err)
	}

	result, err := m.Merge(ctx, request)
	if err != nil {
		if !merger.IsTerminal(err) {
			metrics.NamedCounter(c.metricsScope, opName, "merge_errors", 1)
			return fmt.Errorf("failed to merge for %s: %w", request.GetId(), err)
		}
		if errors.Is(err, merger.ErrInvalidRequest) {
			metrics.NamedCounter(c.metricsScope, opName, "invalid_requests", 1)
			c.logger.Infow("invalid merge request",
				"id", request.GetId(),
				"queue_name", request.GetQueueName(),
				"err", err,
				"attempt", delivery.Attempt(),
				"revisions", producedRevisions(result),
			)
		} else {
			metrics.NamedCounter(c.metricsScope, opName, "merge_conflicts", 1)
			c.logger.Infow("merge conflict detected",
				"id", request.GetId(),
				"queue_name", request.GetQueueName(),
				"attempt", delivery.Attempt(),
				"revisions", producedRevisions(result),
			)
		}
		failed := &runwaymq.MergeResult{
			Id:      request.GetId(),
			Outcome: runwaypb.Outcome_FAILED,
			Reason:  err.Error(),
		}
		// A merger that lands step by step reports the steps that landed before
		// the failure; they stay landed, so the caller must see them.
		if result != nil {
			failed.Steps = result.GetSteps()
		}
		result = failed
	} else {
		// Logged before publish so a publish failure cannot drop the audit line;
		// a redelivery logs again and is told apart by attempt.
		c.logger.Infow("merge completed",
			"id", request.GetId(),
			"queue_name", request.GetQueueName(),
			"step_count", len(request.GetSteps()),
			"strategies", distinctStrategies(request.GetSteps()),
			"attempt", delivery.Attempt(),
			"revisions", producedRevisions(result),
		)
	}

	// Echo the request's queue name so the consumer can route the result by
	// queue without loading state first.
	result.QueueName = request.GetQueueName()

	if err := c.publish(ctx, runwaymq.TopicKeyMergeSignal, result, msg.PartitionKey); err != nil {
		metrics.NamedCounter(c.metricsScope, opName, "publish_errors", 1)
		return fmt.Errorf("failed to publish merge result for %s: %w", request.GetId(), err)
	}

	return nil
}

func distinctStrategies(steps []*runwaymq.MergeStep) []string {
	seen := make(map[string]struct{}, len(steps))
	strategies := make([]string, 0, len(steps))
	for _, step := range steps {
		name := step.GetStrategy().String()
		if _, ok := seen[name]; ok {
			continue
		}
		seen[name] = struct{}{}
		strategies = append(strategies, name)
	}
	return strategies
}

func producedRevisions(result *runwaymq.MergeResult) []string {
	revisions := []string{}
	for _, step := range result.GetSteps() {
		for _, output := range step.GetOutputs() {
			revisions = append(revisions, output.GetId())
		}
	}
	return revisions
}

// publish serializes a MergeResult and publishes it to the given signal topic.
//
// The message ID is the correlation ID with no cause: a request is answered
// once, so a redelivery that re-answers it is meant to dedup rather than tell
// the caller twice. The dead-letter path answers the same request when this
// one never could, and names itself so it cannot be mistaken for a repeat of
// this answer.
func (c *Controller) publish(ctx context.Context, key consumer.TopicKey, result *runwaymq.MergeResult, partitionKey string) error {
	payload, err := runwaymq.Marshal(result)
	if err != nil {
		return fmt.Errorf("failed to serialize merge result: %w", err)
	}

	if err := publish.Message(ctx, c.registry, key, publish.MessageParams{
		Tenant:       result.GetQueueName(),
		ID:           publish.IntentID(result.GetId()),
		Payload:      payload,
		PartitionKey: partitionKey,
	}); err != nil {
		return fmt.Errorf("failed to publish message: %w", err)
	}

	return nil
}

// Name returns the controller name for logging and metrics.
func (c *Controller) Name() string {
	return "merge"
}

// TopicKey returns the topic key this controller subscribes to.
func (c *Controller) TopicKey() consumer.TopicKey {
	return c.topicKey
}

// ConsumerGroup returns the consumer group for offset tracking.
func (c *Controller) ConsumerGroup() string {
	return c.consumerGroup
}
