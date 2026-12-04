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

// Package fixtrack observes accepted fixes without submitting repair work.
package fixtrack

import (
	"context"
	"fmt"
	"maps"
	"net/url"
	"slices"
	"time"

	entityqueue "github.com/uber/submitqueue/platform/base/messagequeue"
	"github.com/uber/submitqueue/platform/consumer"
	"github.com/uber/submitqueue/stovepipe/core/fixhistory"
	mq "github.com/uber/submitqueue/stovepipe/core/messagequeue"
	"github.com/uber/submitqueue/stovepipe/core/requestlog"
	"github.com/uber/submitqueue/stovepipe/entity"
	"github.com/uber/submitqueue/stovepipe/extension/fixer"
	"github.com/uber/submitqueue/stovepipe/extension/storage"
)

// TODO: Move the polling policy into per-queue fix tracking configuration.
const (
	initialPollDelay = 30 * time.Second
	maxPollDelay     = 15 * time.Minute
	// Five doublings reach the delay cap; bound the shift to avoid duration overflow.
	maxPollDoublings = 5
	maxPendingChecks = 128
)

type trackingController struct {
	stores        storage.Factory
	executors     fixer.Factory
	logs          requestlog.Materializer
	consumerGroup string
	now           func() time.Time
}

// NewController tracks reports with the queue's registered executor.
func NewController(stores storage.Factory, executors fixer.Factory, logs requestlog.Materializer, consumerGroup string) consumer.Controller {
	return &trackingController{stores: stores, executors: executors, logs: logs, consumerGroup: consumerGroup, now: time.Now}
}

func (c *trackingController) Name() string                { return "fixtrack" }
func (c *trackingController) TopicKey() consumer.TopicKey { return mq.TopicKeyFixTrack }
func (c *trackingController) ConsumerGroup() string       { return c.consumerGroup }

func (c *trackingController) Process(ctx context.Context, delivery consumer.Delivery) error {
	message := delivery.Message()
	request := &mq.FixTrack{}
	if err := mq.Unmarshal(message.Payload, request); err != nil {
		return fmt.Errorf("deserialize fix identity: %w", err)
	}
	queue, executorID, fixID := request.GetQueueName(), request.GetExecutorId(), request.GetFixId()
	if err := entityqueue.ValidatePayloadQueue(message, queue); err != nil {
		return fmt.Errorf("invalid fix identity: %w", err)
	}
	if executorID == "" || fixID == "" {
		return fmt.Errorf("fix tracking requires executor and fix IDs")
	}
	queueStore, err := c.stores.For(storage.Config{QueueName: queue})
	if err != nil {
		return fmt.Errorf("resolve fix storage: %w", err)
	}
	store := queueStore.GetFixReportStore()
	current, err := store.GetTrackingState(ctx, executorID, fixID)
	if err != nil {
		return err
	}
	if err := fixhistory.ProjectAvailability(ctx, queueStore, c.logs, queue, executorID, fixID, current.Availability); err != nil {
		return err
	}
	if current.State != "" && current.State != entity.FixStatePending {
		return nil
	}
	if delay := current.NextCheckAt - c.now().UnixMilli(); delay > 0 {
		delivery.Hold(delay)
		return nil
	}
	report, err := store.Get(ctx, executorID, fixID)
	if err != nil {
		return err
	}
	observation, err := c.observeFix(ctx, report)
	if err != nil {
		return err
	}

	next := entity.FixTrackingState{FixObservation: observation, Availability: maps.Clone(current.Availability)}
	added := map[string]entity.FixAvailability{}
	for _, change := range observation.ChangeURLs {
		if _, ok := next.Availability[change]; ok {
			continue
		}
		u, err := url.Parse(change)
		if err != nil || u.Host == "" || (u.Scheme != "https" && u.Scheme != "http") {
			return fmt.Errorf("executor returned a non-HTTP change URL")
		}
		if next.Availability == nil {
			next.Availability = make(map[string]entity.FixAvailability)
		}
		first := entity.FixAvailability{Reused: slices.Contains(observation.ExistingChangeURLs, change)}
		next.Availability[change] = first
		added[change] = first
	}
	newVersion := current.Version + 1
	switch observation.State {
	case entity.FixStatePending:
		if newVersion >= maxPendingChecks {
			next.State, next.Reason = entity.FixStateInconclusive, "poll_budget_exhausted"
		} else {
			delay := min(initialPollDelay<<min(current.Version, maxPollDoublings), maxPollDelay)
			next.NextCheckAt = c.now().Add(delay).UnixMilli()
		}
	case entity.FixStateSucceeded, entity.FixStateFailed, entity.FixStateSkipped, entity.FixStateInconclusive:
	default:
		return fmt.Errorf("invalid observed fix state %q", observation.State)
	}
	if err := store.UpdateTrackingState(ctx, executorID, fixID, next, current.Version, newVersion); err != nil {
		return err
	}
	if err := fixhistory.ProjectAvailability(ctx, queueStore, c.logs, queue, executorID, fixID, added); err != nil {
		return err
	}
	if next.State == entity.FixStatePending {
		delivery.Hold(max(next.NextCheckAt-c.now().UnixMilli(), 0))
	}
	return nil
}

func (c *trackingController) observeFix(ctx context.Context, report entity.FixReport) (entity.FixObservation, error) {
	registrations, err := c.executors.For(fixer.Config{QueueName: report.Queue})
	if err != nil {
		return entity.FixObservation{}, fmt.Errorf("resolve fix executor: %w", err)
	}
	for _, registration := range registrations {
		if registration.ID == report.ExecutorID {
			if tracker, ok := registration.Executor.(fixer.ReportTracker); ok {
				return tracker.ObserveFix(ctx, report)
			}
			break
		}
	}
	return entity.FixObservation{State: entity.FixStateInconclusive, Reason: "tracker_unavailable"}, nil
}
