// Copyright (c) 2026 Uber Technologies, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Package dependencyobservation materializes private batch evidence independently
// of public request status and history.
package dependencyobservation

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
	shared "github.com/uber/submitqueue/submitqueue/core/dependencyobservation"
	sqmq "github.com/uber/submitqueue/submitqueue/core/messagequeue"
	"github.com/uber/submitqueue/submitqueue/core/topickey"
	"github.com/uber/submitqueue/submitqueue/entity"
	"github.com/uber/submitqueue/submitqueue/extension/storage"
	gwstorage "github.com/uber/submitqueue/submitqueue/gateway/extension/storage"
	"go.uber.org/zap"
)

// ConsumerGroup isolates projection retries from public summary/history delivery.
const ConsumerGroup = "gateway-dependency-observation"

// Controller maintains retained causal watermarks for the gateway's read model.
type Controller struct {
	stores gwstorage.Factory
	scope  tally.Scope
	logger *zap.SugaredLogger
}

// NewController constructs the private read-model consumer.
func NewController(logger *zap.SugaredLogger, scope tally.Scope, stores gwstorage.Factory) *Controller {
	return &Controller{stores: stores, scope: scope.SubScope("dependency_observation"), logger: logger.Named("dependency_observation")}
}

func (c *Controller) Name() string                { return "dependency_observation" }
func (c *Controller) TopicKey() consumer.TopicKey { return topickey.TopicKeyLog }
func (c *Controller) ConsumerGroup() string       { return ConsumerGroup }

// Process returns failures to this independent group's always-retry policy.
func (c *Controller) Process(ctx context.Context, delivery consumer.Delivery) (retErr error) {
	op := metrics.Begin(c.scope, "process", metrics.StorageLatencyBuckets)
	defer func() { op.Complete(retErr) }()
	msg := delivery.Message()
	envelope := new(sqmq.Log)
	if err := sqmq.Unmarshal(msg.Payload, envelope); err != nil {
		return fmt.Errorf("invalid dependency log envelope")
	}
	if err := entityqueue.ValidatePayloadQueue(msg, envelope.GetQueue()); err != nil {
		return fmt.Errorf("invalid dependency log identity")
	}
	private := envelope.GetDependencyObservation()
	if private == nil && envelope.GetEvent() != sqmq.DependencyObservationEvent {
		return nil
	}
	if private == nil || envelope.GetType() != "event" || envelope.GetEvent() != sqmq.DependencyObservationEvent || len(msg.Payload) > shared.MaxPayloadBytes || envelope.GetStatus() != "" || envelope.GetRequestVersion() != 0 || envelope.GetLastError() != "" || len(envelope.GetMetadata()) != 0 || id.Validate(envelope.GetRequestId()) != nil {
		return fmt.Errorf("invalid dependency observation envelope")
	}
	observation := sqmq.BatchDependenciesFromProto(private)
	if observation.Queue != envelope.GetQueue() {
		return fmt.Errorf("invalid dependency observation identity")
	}
	if err := shared.Validate(observation); err != nil {
		return fmt.Errorf("invalid dependency observation: %w", err)
	}
	stores, err := c.stores.For(gwstorage.Config{QueueName: observation.Queue})
	if err != nil {
		return fmt.Errorf("resolve dependency projection storage: %w", err)
	}
	store := stores.GetBatchDependencyProjectionStore()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		current, err := store.Get(ctx, observation.BatchID)
		if storage.IsNotFound(err) {
			candidate := entity.BatchDependencyProjection{Observation: shared.Clone(observation), Coherent: true, Version: 1}
			if err = store.Create(ctx, candidate); errors.Is(err, storage.ErrAlreadyExists) {
				continue
			}
			return err
		}
		if err != nil {
			return fmt.Errorf("read dependency projection: %w", err)
		}
		next, changed := mergeObservation(current, observation, time.Now().UnixMilli())
		if !changed {
			return nil
		}
		if current.Version == math.MaxInt32 {
			return fmt.Errorf("dependency projection version exhausted")
		}
		newVersion := current.Version + 1
		if err = store.Update(ctx, next, current.Version, newVersion); errors.Is(err, storage.ErrVersionMismatch) {
			continue
		}
		if err != nil {
			return fmt.Errorf("write dependency projection: %w", err)
		}
		if next.Conflicted || next.CoordinatesConflicted {
			c.logger.Warnw("dependency observation quarantined", "queue", observation.Queue, "coordinate_conflict", next.CoordinatesConflicted)
		}
		return nil
	}
}
