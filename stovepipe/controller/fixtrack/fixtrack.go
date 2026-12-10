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
	"errors"
	"fmt"
	"maps"
	"math"
	"net/url"
	"slices"
	"time"

	entityqueue "github.com/uber/submitqueue/platform/base/messagequeue"
	"github.com/uber/submitqueue/platform/consumer"
	"github.com/uber/submitqueue/platform/errs"
	"github.com/uber/submitqueue/stovepipe/core/fixhistory"
	mq "github.com/uber/submitqueue/stovepipe/core/messagequeue"
	"github.com/uber/submitqueue/stovepipe/core/queueconfig"
	"github.com/uber/submitqueue/stovepipe/core/requestlog"
	"github.com/uber/submitqueue/stovepipe/entity"
	"github.com/uber/submitqueue/stovepipe/extension/fixer"
	queueconfigprovider "github.com/uber/submitqueue/stovepipe/extension/queueconfig"
	"github.com/uber/submitqueue/stovepipe/extension/storage"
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
	logs := &trackingLogs{Materializer: c.logs}
	nextPollAt, trackingErr := c.trackReport(ctx, queueStore, request, logs)
	if trackingErr != nil {
		if hookErr := logs.enqueueError(); hookErr != nil {
			return errs.Group(trackingErr, hookErr)
		}
		return trackingErr
	}
	if nextPollAt != 0 {
		// The next poll retries the hooks without spending the delivery's retry budget.
		delivery.Hold(max(nextPollAt-c.now().UnixMilli(), 0))
		return nil
	}
	return logs.enqueueError()
}

// trackReport returns the next poll's Unix millisecond timestamp, or zero when there is no poll.
func (c *trackingController) trackReport(ctx context.Context, queueStore storage.Storage, request *mq.FixTrack, logs requestlog.Materializer) (int64, error) {
	queue, executorID, fixID := request.GetQueueName(), request.GetExecutorId(), request.GetFixId()
	store := queueStore.GetFixReportStore()
	current, err := store.GetTrackingState(ctx, executorID, fixID)
	if err != nil {
		return 0, err
	}
	if err := fixhistory.ProjectReportedFix(ctx, queueStore, logs, queue, executorID, fixID, current.Availability); err != nil {
		return 0, err
	}
	reportID := request.GetReportId()
	progress := current.Reports[reportID]
	if !reportNeedsObservation(progress) {
		return 0, nil
	}
	cfg, err := c.configs.Get(ctx, queue)
	if err != nil {
		return 0, fmt.Errorf("load fix tracking configuration for %q: %w", queue, err)
	}
	manual := cfg.Stages.FixTrack.ManualWake
	if !manual && progress.NextCheckAt > c.now().UnixMilli() {
		return progress.NextCheckAt, nil
	}
	report, err := store.Get(ctx, executorID, fixID, reportID)
	if err != nil {
		return 0, err
	}
	observation, err := c.observeFix(ctx, report)
	if err != nil {
		return 0, err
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
			return 0, fmt.Errorf("executor returned a non-HTTP change URL")
		}
		if next.Availability == nil {
			next.Availability = make(map[string]entity.FixAvailability)
		}
		first := entity.FixAvailability{Reused: slices.Contains(observation.ExistingChangeURLs, change)}
		next.Availability[change] = first
		added[change] = first
	}
	progress, err = nextReportProgress(observation, progress.Checks, cfg.Stages.FixTrack, c.now())
	if err != nil {
		return 0, err
	}
	newVersion := current.Version + 1
	next = withReportProgress(next, reportID, progress)
	if err := store.UpdateTrackingState(ctx, executorID, fixID, next, current.Version, newVersion); err != nil {
		return 0, err
	}
	if len(added) != 0 {
		if err := fixhistory.ProjectReportedFix(ctx, queueStore, logs, queue, executorID, fixID, added); err != nil {
			return 0, err
		}
	}
	return progress.NextCheckAt, nil
}

// trackingLogs lets tracking finish durable history writes even when hook enqueueing fails.
// Other failures still stop projection immediately.
type trackingLogs struct {
	requestlog.Materializer
	hookErrors []error
}

func (l *trackingLogs) PersistLog(ctx context.Context, store storage.Storage, log entity.RequestLog) error {
	err := l.Materializer.PersistLog(ctx, store, log)
	if errors.Is(err, requestlog.ErrHookPublish) {
		l.hookErrors = append(l.hookErrors, err)
		return nil
	}
	return err
}

func (l *trackingLogs) enqueueError() error {
	return errs.Group(l.hookErrors...)
}

func reportNeedsObservation(progress entity.FixReportProgress) bool {
	// A pending phase with no scheduled poll is complete for this delivery; new data has its own report ID.
	return progress.State == "" || (progress.State == entity.FixStatePending && progress.NextCheckAt != 0)
}

func nextReportProgress(observation entity.FixObservation, checks int32, cfg queueconfig.FixTrack, now time.Time) (entity.FixReportProgress, error) {
	switch observation.State {
	case entity.FixStatePending, entity.FixStateSucceeded, entity.FixStateFailed, entity.FixStateSkipped, entity.FixStateInconclusive:
	default:
		return entity.FixReportProgress{}, fmt.Errorf("invalid observed fix state %q", observation.State)
	}
	next := entity.FixReportProgress{FixObservation: observation, Checks: checks}
	if cfg.ManualWake {
		return next, nil
	}
	if next.Checks < math.MaxInt32 {
		next.Checks++
	}
	if next.State != entity.FixStatePending {
		return next, nil
	}
	if next.Checks >= cfg.MaxPendingChecks {
		next.State, next.Reason = entity.FixStateInconclusive, "poll_budget_exhausted"
		return next, nil
	}
	delayMs := cfg.InitialPollDelayMs
	for remaining := next.Checks - 1; remaining > 0 && delayMs < cfg.MaxPollDelayMs; remaining-- {
		if delayMs > cfg.MaxPollDelayMs-delayMs {
			delayMs = cfg.MaxPollDelayMs
		} else {
			delayMs *= 2
		}
	}
	next.NextCheckAt = now.Add(time.Duration(delayMs) * time.Millisecond).UnixMilli()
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

func withReportProgress(snapshot entity.FixTrackingState, reportID string, progress entity.FixReportProgress) entity.FixTrackingState {
	snapshot.Reports = maps.Clone(snapshot.Reports)
	if snapshot.Reports == nil {
		snapshot.Reports = map[string]entity.FixReportProgress{}
	}
	snapshot.Reports[reportID] = progress
	return snapshot
}
