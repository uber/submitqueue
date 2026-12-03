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

// Package fixreconcile observes accepted fixes without submitting repair work.
package fixreconcile

import (
	"context"
	"crypto/sha256"
	"fmt"
	"time"

	entityqueue "github.com/uber/submitqueue/platform/base/messagequeue"
	"github.com/uber/submitqueue/platform/consumer"
	"github.com/uber/submitqueue/platform/publish"
	mq "github.com/uber/submitqueue/stovepipe/core/messagequeue"
	"github.com/uber/submitqueue/stovepipe/entity"
	"github.com/uber/submitqueue/stovepipe/extension/fixer"
	"github.com/uber/submitqueue/stovepipe/extension/storage"
)

const maxPendingChecks = 128

// Schedule names the immutable result occurrence, so a replay can recover a missed enqueue.
func Schedule(ctx context.Context, registry consumer.TopicRegistry, queue, executorID, fixID string) error {
	payload, err := mq.Marshal(&mq.ReconcileFix{QueueName: queue, ExecutorId: executorID, FixId: fixID})
	if err != nil {
		return fmt.Errorf("marshal fix identity: %w", err)
	}
	identity := fmt.Sprintf("%x", sha256.Sum256([]byte(fmt.Sprintf("%d:%s%s", len(executorID), executorID, fixID))))
	return publish.Message(ctx, registry, mq.TopicKeyFixReconcile, publish.MessageParams{
		Tenant: queue, PartitionKey: identity, ID: publish.IntentID(identity, "result-recorded"), Payload: payload,
	})
}

type reconciliationController struct {
	stores        storage.Factory
	executors     fixer.Factory
	consumerGroup string
	now           func() time.Time
}

// NewController uses the queue's registered executor to observe fix results.
func NewController(stores storage.Factory, executors fixer.Factory, consumerGroup string) consumer.Controller {
	return &reconciliationController{stores: stores, executors: executors, consumerGroup: consumerGroup, now: time.Now}
}

func (c *reconciliationController) Name() string                { return "fixreconcile" }
func (c *reconciliationController) TopicKey() consumer.TopicKey { return mq.TopicKeyFixReconcile }
func (c *reconciliationController) ConsumerGroup() string       { return c.consumerGroup }

func (c *reconciliationController) Process(ctx context.Context, delivery consumer.Delivery) error {
	message := delivery.Message()
	request := &mq.ReconcileFix{}
	if err := mq.Unmarshal(message.Payload, request); err != nil {
		return fmt.Errorf("deserialize fix identity: %w", err)
	}
	queue, executorID, fixID := request.GetQueueName(), request.GetExecutorId(), request.GetFixId()
	if err := entityqueue.ValidatePayloadQueue(message, queue); err != nil {
		return fmt.Errorf("invalid fix identity: %w", err)
	}
	if executorID == "" || fixID == "" {
		return fmt.Errorf("fix reconciliation requires executor and fix IDs")
	}
	queueStore, err := c.stores.For(storage.Config{QueueName: queue})
	if err != nil {
		return fmt.Errorf("resolve fix storage: %w", err)
	}
	store := queueStore.GetFixResultStore()
	current, err := store.GetReconciliation(ctx, executorID, fixID)
	if err != nil {
		return err
	}
	if current.State != "" && current.State != entity.FixStatePending {
		return nil
	}
	if delay := current.NextCheckAt - c.now().UnixMilli(); delay > 0 {
		delivery.Hold(delay)
		return nil
	}
	result, err := store.Get(ctx, executorID, fixID)
	if err != nil {
		return err
	}
	observation, err := c.observeFix(ctx, result)
	if err != nil {
		return err
	}

	next := entity.FixReconciliation{FixObservation: observation}
	newVersion := current.Version + 1
	switch observation.State {
	case entity.FixStatePending:
		if newVersion >= maxPendingChecks {
			next.State, next.Reason = entity.FixStateInconclusive, "poll_budget_exhausted"
		} else {
			delay := min(30*time.Second<<min(current.Version, 5), 15*time.Minute)
			next.NextCheckAt = c.now().Add(delay).UnixMilli()
		}
	case entity.FixStateSucceeded, entity.FixStateFailed, entity.FixStateSkipped, entity.FixStateInconclusive:
	default:
		return fmt.Errorf("invalid observed fix state %q", observation.State)
	}
	if err := store.UpdateReconciliation(ctx, executorID, fixID, next, current.Version, newVersion); err != nil {
		return err
	}
	if next.State == entity.FixStatePending {
		delivery.Hold(max(next.NextCheckAt-c.now().UnixMilli(), 0))
	}
	return nil
}

func (c *reconciliationController) observeFix(ctx context.Context, result entity.FixResult) (entity.FixObservation, error) {
	registrations, err := c.executors.For(fixer.Config{QueueName: result.Queue})
	if err != nil {
		return entity.FixObservation{}, fmt.Errorf("resolve fix executor: %w", err)
	}
	for _, registration := range registrations {
		if registration.ID == result.ExecutorID {
			if reconciler, ok := registration.Executor.(fixer.ResultReconciler); ok {
				return reconciler.ObserveFix(ctx, result)
			}
			break
		}
	}
	return entity.FixObservation{State: entity.FixStateInconclusive, Reason: "reconciler_unavailable"}, nil
}
