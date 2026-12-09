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

package log

import (
	"context"
	"fmt"

	"github.com/uber-go/tally"
	entityqueue "github.com/uber/submitqueue/platform/base/messagequeue"
	"github.com/uber/submitqueue/platform/consumer"
	"github.com/uber/submitqueue/platform/metrics"
	sqmq "github.com/uber/submitqueue/submitqueue/core/messagequeue"
	requestcore "github.com/uber/submitqueue/submitqueue/gateway/core/request"
	"go.uber.org/zap"
)

// Controller materializes gateway-owned request logs from primary or recovery deliveries.
type Controller struct {
	logger        *zap.SugaredLogger
	metricsScope  tally.Scope
	materializer  *requestcore.Materializer
	topicKey      consumer.TopicKey
	consumerGroup string
}

// Verify Controller implements consumer.Controller interface at compile time.
var _ consumer.Controller = (*Controller)(nil)

// NewController creates a new log controller for the gateway.
func NewController(
	logger *zap.SugaredLogger,
	scope tally.Scope,
	materializer *requestcore.Materializer,
	topicKey consumer.TopicKey,
	consumerGroup string,
) *Controller {
	return &Controller{
		logger:        logger.Named("log_controller").With("topic_key", topicKey, "consumer_group", consumerGroup),
		metricsScope:  scope.SubScope("log_controller").Tagged(map[string]string{"topic_key": topicKey.String(), "consumer_group": consumerGroup}),
		materializer:  materializer,
		topicKey:      topicKey,
		consumerGroup: consumerGroup,
	}
}

// Process processes a log delivery from the queue.
// Deserializes the request log entry and persists it to storage.
// Returns nil to ack (success), or error to nack (retry).
func (c *Controller) Process(ctx context.Context, delivery consumer.Delivery) error {
	const opName = "process"

	msg := delivery.Message()

	logEntry, err := sqmq.UnmarshalRequestLog(msg.Payload)
	if err != nil {
		metrics.NamedCounter(c.metricsScope, opName, "deserialize_errors", 1)
		return fmt.Errorf("failed to deserialize request log: %w", err)
	}
	if err := entityqueue.ValidatePayloadQueue(msg, logEntry.Queue); err != nil {
		metrics.NamedCounter(c.metricsScope, opName, "identity_errors", 1)
		return fmt.Errorf("invalid message identity: %w", err)
	}
	if logEntry.Type == "event" && string(logEntry.Event) == sqmq.DependencyObservationEvent {
		// Private observations have their own read-model consumer. Neither their
		// payload nor their safe legacy envelope belongs in public History.
		return nil
	}

	c.logger.Debugw("received request log entry",
		"request_id", logEntry.RequestID,
		"status", string(logEntry.Status),
		"request_version", logEntry.RequestVersion,
		"attempt", delivery.Attempt(),
	)

	if err := c.materializer.PersistLog(ctx, logEntry); err != nil {
		metrics.NamedCounter(c.metricsScope, opName, "storage_errors", 1)
		return fmt.Errorf("failed to persist request log: %w", err)
	}

	return nil
}

// Name returns the controller name for logging and metrics.
func (c *Controller) Name() string {
	return "log"
}

// TopicKey returns the topic key this controller subscribes to.
func (c *Controller) TopicKey() consumer.TopicKey {
	return c.topicKey
}

// ConsumerGroup returns the consumer group for offset tracking.
func (c *Controller) ConsumerGroup() string {
	return c.consumerGroup
}
