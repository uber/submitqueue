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
	queueconfigprovider "github.com/uber/submitqueue/stovepipe/extension/queueconfig"
	"github.com/uber/submitqueue/stovepipe/extension/storage"
)

// TODO: Move polling intervals and the pending-check limit into per-queue configuration.
const (
	initialPollDelay = 30 * time.Second
	maxPollDelay     = 15 * time.Minute
	// Five doublings reach the delay cap; bound the shift to avoid duration overflow.
	maxPollDoublings = 5
	maxPendingChecks = 128
)

type trackingController struct {
	configs       queueconfigprovider.Store
	stores        storage.Factory
	executors     fixer.Factory
	logs          requestlog.Materializer
	consumerGroup string
	now           func() time.Time
}

// NewController tracks reports with the queue's registered executor.
func NewController(stores storage.Factory, executors fixer.Factory, logs requestlog.Materializer, configs queueconfigprovider.Store, consumerGroup string) consumer.Controller {
	return &trackingController{configs: configs, stores: stores, executors: executors, logs: logs, consumerGroup: consumerGroup, now: time.Now}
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
	reportID := request.GetReportId()
	progress := reportProgress(current, reportID)
	if !reportNeedsObservation(progress) {
		return nil
	}
	cfg, err := c.configs.Get(ctx, queue)
	if err != nil {
		return fmt.Errorf("load fix tracking configuration for %q: %w", queue, err)
	}
	manual := cfg.Stages.FixTrack.ManualWake
	if delay := progress.NextCheckAt - c.now().UnixMilli(); !manual && delay > 0 {
		delivery.Hold(delay)
		return nil
	}
	report, err := store.Get(ctx, executorID, fixID, reportID)
	if err != nil {
		return err
	}
	observation, err := c.observeFix(ctx, report)
	if err != nil {
		return err
	}

	next := current
	next.Availability = maps.Clone(current.Availability)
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
	progress, err = nextReportProgress(observation, progress.Checks, manual, c.now())
	if err != nil {
		return err
	}
	newVersion := current.Version + 1
	next = withReportProgress(next, reportID, progress)
	if err := store.UpdateTrackingState(ctx, executorID, fixID, next, current.Version, newVersion); err != nil {
		return err
	}
	if err := fixhistory.ProjectAvailability(ctx, queueStore, c.logs, queue, executorID, fixID, added); err != nil {
		return err
	}
	if progress.NextCheckAt != 0 {
		delivery.Hold(max(progress.NextCheckAt-c.now().UnixMilli(), 0))
	}
	return nil
}

func reportNeedsObservation(progress entity.FixReportProgress) bool {
	// A pending phase with no scheduled poll is complete for this delivery; new data has its own report ID.
	return progress.State == "" || (progress.State == entity.FixStatePending && progress.NextCheckAt != 0)
}

func nextReportProgress(observation entity.FixObservation, checks int32, manual bool, now time.Time) (entity.FixReportProgress, error) {
	switch observation.State {
	case entity.FixStatePending, entity.FixStateSucceeded, entity.FixStateFailed, entity.FixStateSkipped, entity.FixStateInconclusive:
	default:
		return entity.FixReportProgress{}, fmt.Errorf("invalid observed fix state %q", observation.State)
	}
	next := entity.FixReportProgress{FixObservation: observation, Checks: checks}
	if manual {
		return next, nil
	}
	next.Checks++
	if next.State != entity.FixStatePending {
		return next, nil
	}
	if next.Checks >= maxPendingChecks {
		next.State, next.Reason = entity.FixStateInconclusive, "poll_budget_exhausted"
		return next, nil
	}
	delay := min(initialPollDelay<<min(next.Checks-1, maxPollDoublings), maxPollDelay)
	next.NextCheckAt = now.Add(delay).UnixMilli()
	return next, nil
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

func reportProgress(snapshot entity.FixTrackingState, reportID string) entity.FixReportProgress {
	if reportID != "" {
		return snapshot.Reports[reportID]
	}
	checks := snapshot.UnnamedChecks
	// Older poll-only snapshots used the shared version as their unnamed budget. A pending manual check has no deadline.
	if checks == 0 && len(snapshot.Reports) == 0 && snapshot.NextCheckAt != 0 {
		checks = snapshot.Version
	}
	return entity.FixReportProgress{FixObservation: snapshot.FixObservation, NextCheckAt: snapshot.NextCheckAt, Checks: checks}
}

func withReportProgress(snapshot entity.FixTrackingState, reportID string, progress entity.FixReportProgress) entity.FixTrackingState {
	if reportID == "" {
		snapshot.FixObservation, snapshot.NextCheckAt = progress.FixObservation, progress.NextCheckAt
		snapshot.UnnamedChecks = progress.Checks
		return snapshot
	}
	snapshot.Reports = maps.Clone(snapshot.Reports)
	if len(snapshot.Reports) == 0 {
		snapshot.UnnamedChecks = reportProgress(snapshot, "").Checks
		snapshot.Reports = make(map[string]entity.FixReportProgress)
	}
	snapshot.Reports[reportID] = progress
	return snapshot
}
