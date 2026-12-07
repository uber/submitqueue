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

// Package periodicmetrics runs injected metric-collection tasks on recurring
// deliveries. Each controller registration owns one task and topic.
package periodicmetrics

//go:generate mockgen -source=controller.go -destination=mock/controller_mock.go -package=mock

import (
	"context"
	"fmt"
	"time"

	entityqueue "github.com/uber/submitqueue/platform/base/messagequeue"
	"github.com/uber/submitqueue/platform/consumer"
	"github.com/uber/submitqueue/platform/publish"
	stovepipemq "github.com/uber/submitqueue/stovepipe/core/messagequeue"
	"github.com/uber/submitqueue/stovepipe/core/queueconfig"
	queueconfigprovider "github.com/uber/submitqueue/stovepipe/extension/queueconfig"
	"go.uber.org/zap"
)

// Task collects one kind of metrics for a queue. The controller owns recurrence
// and logs Observe errors without terminating the recurring delivery.
// Observe may run concurrently for different queues.
type Task interface {
	Observe(ctx context.Context, queue string) error
}

type controller struct {
	logger           *zap.SugaredLogger
	configs          queueconfigprovider.Store
	metricsConfigFor func(queueconfig.Stages) queueconfig.MetricsConfig
	task             Task
	topicKey         consumer.TopicKey
	consumerGroup    string
	now              func() time.Time
}

// NewController runs one task and topic using the selected per-queue configuration.
func NewController(logger *zap.SugaredLogger, task Task, configs queueconfigprovider.Store, metricsConfigFor func(queueconfig.Stages) queueconfig.MetricsConfig, topicKey consumer.TopicKey, consumerGroup string) consumer.Controller {
	return &controller{logger: logger, task: task, configs: configs, metricsConfigFor: metricsConfigFor, topicKey: topicKey, consumerGroup: consumerGroup, now: time.Now}
}

// Schedule seeds one recurring delivery per queue and task topic. Replicas
// deduplicate; the delivery stays unacknowledged between observations.
func Schedule(ctx context.Context, registry consumer.TopicRegistry, topicKey consumer.TopicKey, queue string) error {
	if queue == "" {
		return fmt.Errorf("cannot schedule an unnamed queue")
	}
	payload, err := stovepipemq.Marshal(&stovepipemq.PeriodicMetrics{QueueName: queue})
	if err != nil {
		return fmt.Errorf("marshal periodic metrics task: %w", err)
	}
	// Deduplication already scopes the ID to the tenant, topic, and partition.
	return publish.Message(ctx, registry, topicKey, publish.MessageParams{
		Tenant:       queue,
		ID:           topicKey.String(),
		Payload:      payload,
		PartitionKey: queue,
	})
}

func (c *controller) Process(ctx context.Context, delivery consumer.Delivery) error {
	message := delivery.Message()
	request := &stovepipemq.PeriodicMetrics{}
	if err := stovepipemq.Unmarshal(message.Payload, request); err != nil {
		return fmt.Errorf("deserialize periodic metrics task: %w", err)
	}
	if err := entityqueue.ValidatePayloadQueue(message, request.GetQueueName()); err != nil {
		return fmt.Errorf("invalid periodic metrics identity: %w", err)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	cfg, err := c.configs.Get(ctx, request.GetQueueName())
	if err != nil {
		return fmt.Errorf("load periodic metrics configuration: %w", err)
	}
	metricsConfig := c.metricsConfigFor(cfg.Stages)
	started := c.now()
	observeCtx, cancel := context.WithTimeout(ctx, time.Duration(metricsConfig.TimeoutMs)*time.Millisecond)
	defer cancel()
	if err := c.task.Observe(observeCtx, request.GetQueueName()); err != nil {
		c.logger.Errorw("failed to observe periodic metrics", "task", c.Name(), "queue", request.GetQueueName(), "error", err)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	// Keep the durable task alive after observation failures; the next sample is fresh work.
	delivery.Hold(max(time.Duration(metricsConfig.PeriodMs)*time.Millisecond-c.now().Sub(started), 0).Milliseconds())
	return nil
}

func (c *controller) Name() string                { return c.topicKey.String() }
func (c *controller) TopicKey() consumer.TopicKey { return c.topicKey }
func (c *controller) ConsumerGroup() string       { return c.consumerGroup }
