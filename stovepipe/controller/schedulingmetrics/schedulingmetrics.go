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

// Package schedulingmetrics observes admission, dispatch, and validation progress.
package schedulingmetrics

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/uber-go/tally"
	entityqueue "github.com/uber/submitqueue/platform/base/messagequeue"
	"github.com/uber/submitqueue/platform/extension/consumergate"
	"github.com/uber/submitqueue/platform/metrics"
	"github.com/uber/submitqueue/stovepipe/controller/periodicmetrics"
	"github.com/uber/submitqueue/stovepipe/core/requestlog"
	"github.com/uber/submitqueue/stovepipe/core/trackingprogress"
	"github.com/uber/submitqueue/stovepipe/entity"
	"github.com/uber/submitqueue/stovepipe/extension/buildrunner"
	"github.com/uber/submitqueue/stovepipe/extension/queueconfig"
	"github.com/uber/submitqueue/stovepipe/extension/sourcecontrol"
	"github.com/uber/submitqueue/stovepipe/extension/storage"
)

const (
	_pageSize    = 100
	_metricsName = "schedulingmetrics"
)

// ConsumerGroups identifies the execution gates consulted by the collector.
type ConsumerGroups struct {
	// Process is the admission controller's consumer group.
	Process string

	// Build is the build-dispatch controller's consumer group.
	Build string
}

type schedulingSnapshot struct {
	pendingRequestCount           int
	processPaused                 bool
	headPendingIngestion          bool
	processingRequestCount        int
	oldestPendingDispatchAtMs     int64
	oldestActiveBuildAtMs         int64
	oldestPendingFinalizationAtMs int64
	queuedBuildCount              int
	runningBuildCount             int
	unrecordedBuildCompletions    int
	inFlightRequestCount          int32
	concurrencyLimit              int32
}

type task struct {
	scope          tally.Scope
	stores         storage.Factory
	queueConfigs   queueconfig.Store
	sourceControls sourcecontrol.Factory
	buildRunners   buildrunner.Factory
	executionGate  consumergate.Gate
	consumerGroups ConsumerGroups
	now            func() time.Time
}

// NewTask collects queue snapshots. Hosts supply the same execution gate
// and consumer-group identities used by admission and build dispatch.
func NewTask(
	scope tally.Scope,
	stores storage.Factory,
	queueConfigs queueconfig.Store,
	sourceControls sourcecontrol.Factory,
	buildRunners buildrunner.Factory,
	executionGate consumergate.Gate,
	consumerGroups ConsumerGroups,
) periodicmetrics.Task {
	return &task{
		scope:          scope,
		stores:         stores,
		queueConfigs:   queueConfigs,
		sourceControls: sourceControls,
		buildRunners:   buildRunners,
		executionGate:  executionGate,
		consumerGroups: consumerGroups,
		now:            time.Now,
	}
}

func (c *task) Observe(ctx context.Context, queue string) error {
	result, err := c.collectSnapshot(ctx, queue)
	if err == nil {
		err = ctx.Err()
	}

	queueTag := metrics.NewTag("queue", queue)
	if err != nil {
		metrics.NamedGauge(c.scope, _metricsName, "snapshot_valid", 0, queueTag)
		metrics.NamedCounter(c.scope, _metricsName, "errors", 1, queueTag)
		return err
	}

	processPaused := 0.0
	if result.processPaused {
		processPaused = 1
	}

	headPendingIngestion := 0.0
	if result.headPendingIngestion {
		headPendingIngestion = 1
	}

	metrics.NamedGauge(c.scope, _metricsName, "pending_requests", float64(result.pendingRequestCount), queueTag)
	metrics.NamedGauge(c.scope, _metricsName, "process_paused", processPaused, queueTag)
	metrics.NamedGauge(c.scope, _metricsName, "processing_requests", float64(result.processingRequestCount), queueTag)
	metrics.NamedGauge(c.scope, _metricsName, "head_pending_ingestion", headPendingIngestion, queueTag)

	metrics.NamedGauge(c.scope, _metricsName, "oldest_pending_dispatch_timestamp_seconds", float64(result.oldestPendingDispatchAtMs)/1000, queueTag)
	metrics.NamedGauge(c.scope, _metricsName, "oldest_active_build_timestamp_seconds", float64(result.oldestActiveBuildAtMs)/1000, queueTag)
	metrics.NamedGauge(c.scope, _metricsName, "oldest_pending_finalization_timestamp_seconds", float64(result.oldestPendingFinalizationAtMs)/1000, queueTag)
	metrics.NamedGauge(c.scope, _metricsName, "unrecorded_build_completions", float64(result.unrecordedBuildCompletions), queueTag)

	metrics.NamedGauge(c.scope, _metricsName, "queued_builds", float64(result.queuedBuildCount), queueTag)
	metrics.NamedGauge(c.scope, _metricsName, "running_builds", float64(result.runningBuildCount), queueTag)
	metrics.NamedGauge(c.scope, _metricsName, "in_flight_requests", float64(result.inFlightRequestCount), queueTag)
	metrics.NamedGauge(c.scope, _metricsName, "concurrency_limit", float64(result.concurrencyLimit), queueTag)

	metrics.NamedGauge(c.scope, _metricsName, "snapshot_timestamp_seconds", float64(c.now().UnixMilli())/1000, queueTag)
	metrics.NamedGauge(c.scope, _metricsName, "snapshot_valid", 1, queueTag)
	metrics.NamedCounter(c.scope, _metricsName, "observed", 1, queueTag)

	return nil
}

func (c *task) collectSnapshot(ctx context.Context, queue string) (schedulingSnapshot, error) {
	if err := ctx.Err(); err != nil {
		return schedulingSnapshot{}, err
	}

	if queue == "" || c.consumerGroups.Process == "" || c.consumerGroups.Build == "" {
		return schedulingSnapshot{}, fmt.Errorf("queue and execution consumer groups are required")
	}

	store, err := c.stores.For(storage.Config{QueueName: queue})
	if err != nil {
		return schedulingSnapshot{}, fmt.Errorf("resolve scheduling storage: %w", err)
	}

	queueConfig, err := c.queueConfigs.Get(ctx, queue)
	if err != nil {
		return schedulingSnapshot{}, fmt.Errorf("load scheduling configuration: %w", err)
	}

	sourceControl, err := c.sourceControls.For(sourcecontrol.Config{QueueName: queue})
	if err != nil {
		return schedulingSnapshot{}, fmt.Errorf("resolve scheduling source control: %w", err)
	}

	headURI, err := sourceControl.Latest(ctx)
	if err != nil {
		return schedulingSnapshot{}, fmt.Errorf("resolve scheduling ref head: %w", err)
	}

	processGateEntry, err := c.executionGate.Enter(ctx, consumergate.Key{
		ConsumerGroup: c.consumerGroups.Process,
		Partition: entityqueue.PartitionIdentity{
			Tenant:       queue,
			PartitionKey: queue,
		},
	})
	if err != nil {
		return schedulingSnapshot{}, fmt.Errorf("read process gate: %w", err)
	}

	result := schedulingSnapshot{
		headPendingIngestion: true,
		processPaused:        processGateEntry.Blocked(),
		concurrencyLimit:     queueConfig.Stages.Process.MaxConcurrent,
	}

	queueRow, err := store.GetQueueStore().Get(ctx, queue)
	if errors.Is(err, storage.ErrNotFound) {
		return result, nil
	}
	if err != nil {
		return schedulingSnapshot{}, fmt.Errorf("load scheduling queue: %w", err)
	}
	if queueRow.Name != queue || queueRow.InFlightCount < 0 {
		return schedulingSnapshot{}, fmt.Errorf("invalid scheduling queue")
	}
	result.inFlightRequestCount = queueRow.InFlightCount

	latestRequestSeen := false
	afterRequestID := ""
	var issueCheckpoint, projectCheckpoint trackingprogress.Checkpoint
	checkpointsRead := false

	for {
		if err := ctx.Err(); err != nil {
			return schedulingSnapshot{}, err
		}

		requestIDs, err := store.GetActiveRequestStore().List(ctx, afterRequestID, _pageSize)
		if err != nil {
			return schedulingSnapshot{}, fmt.Errorf("list active requests: %w", err)
		}

		for _, requestID := range requestIDs {
			if err := ctx.Err(); err != nil {
				return schedulingSnapshot{}, err
			}

			request, err := store.GetRequestStore().Get(ctx, requestID)
			if err != nil {
				return schedulingSnapshot{}, fmt.Errorf("load active request %s: %w", requestID, err)
			}
			if request.Queue != queue {
				return schedulingSnapshot{}, fmt.Errorf("active request queue mismatch")
			}

			if request.ID == queueRow.LatestRequestID {
				latestRequestSeen = true
				result.headPendingIngestion = request.URI != headURI
			}

			if request.State.IsTerminal() {
				if request.TerminalBuildID != "" {
					if !checkpointsRead {
						issueCheckpoint, err = trackingprogress.ReadIssueCheckpoint(ctx, store)
						if err != nil {
							return schedulingSnapshot{}, err
						}
						if queueConfig.Stages.ProjectAnalysis.Enabled {
							projectCheckpoint, err = trackingprogress.ReadProjectCheckpoint(ctx, store)
							if err != nil {
								return schedulingSnapshot{}, err
							}
						}
						checkpointsRead = true
					}
					issueFinished, err := issueCheckpoint.HasProcessed(request.ID)
					if err != nil {
						return schedulingSnapshot{}, err
					}
					if !issueFinished {
						continue
					}
					if queueConfig.Stages.ProjectAnalysis.Enabled &&
						(request.State == entity.RequestStateSucceeded || request.State == entity.RequestStateFailed) {
						projectFinished, err := projectCheckpoint.HasProcessed(request.ID)
						if err != nil {
							return schedulingSnapshot{}, err
						}
						if !projectFinished {
							continue
						}
					}
				}
				if err := store.GetActiveRequestStore().Delete(ctx, requestID); err != nil {
					return schedulingSnapshot{}, fmt.Errorf("remove terminal request: %w", err)
				}
				continue
			}

			switch request.State {
			case entity.RequestStateAccepted:
				if queueRow.LatestRequestID == "" {
					continue
				}

				order, err := entity.CompareRequestID(request.ID, queueRow.LatestRequestID)
				if err != nil {
					return schedulingSnapshot{}, fmt.Errorf("compare pending request: %w", err)
				}

				if order >= 0 || request.BuildStrategy == entity.BuildStrategyFull {
					result.pendingRequestCount++
				}

			case entity.RequestStateProcessing:
				result.processingRequestCount++
				if err := c.observeProcessingRequest(ctx, store, request, &result); err != nil {
					return schedulingSnapshot{}, err
				}

			default:
				return schedulingSnapshot{}, fmt.Errorf("unknown active request state")
			}
		}

		if len(requestIDs) < _pageSize {
			break
		}
		afterRequestID = requestIDs[len(requestIDs)-1]
	}

	if queueRow.LatestRequestID != "" && !latestRequestSeen {
		latestRequest, err := store.GetRequestStore().Get(ctx, queueRow.LatestRequestID)
		if err != nil {
			return schedulingSnapshot{}, fmt.Errorf("load latest scheduling request: %w", err)
		}
		if latestRequest.Queue != queue {
			return schedulingSnapshot{}, fmt.Errorf("latest request queue mismatch")
		}
		if !latestRequest.State.IsTerminal() {
			return schedulingSnapshot{}, fmt.Errorf("latest active request is not indexed")
		}
		result.headPendingIngestion = latestRequest.URI != headURI
	}

	return result, nil
}

func (c *task) observeProcessingRequest(
	ctx context.Context,
	store storage.Storage,
	request entity.Request,
	result *schedulingSnapshot,
) error {
	history := store.GetRequestLogStore()
	admission := requestlog.NewRequestEventLog(request, entity.RequestEventAdmitted, request.ID, nil)
	admitted, err := history.Get(ctx, request.ID, admission.ID)
	if err != nil {
		return fmt.Errorf("read request admission: %w", err)
	}
	if admitted.Queue != request.Queue || admitted.TimestampMs <= 0 {
		return fmt.Errorf("invalid request admission log")
	}

	var triggeredAtMs int64
	if request.BuildID != "" {
		trigger := requestlog.NewRequestEventLog(request, entity.RequestEventBuildTriggered, request.BuildID, nil)
		triggered, err := history.Get(ctx, request.ID, trigger.ID)
		if err != nil && !errors.Is(err, storage.ErrNotFound) {
			return fmt.Errorf("read build trigger: %w", err)
		}
		if err == nil {
			if triggered.Queue != request.Queue || triggered.TimestampMs <= 0 {
				return fmt.Errorf("invalid build trigger log")
			}
			triggeredAtMs = triggered.TimestampMs
		}
	}

	if triggeredAtMs == 0 {
		buildGateEntry, err := c.executionGate.Enter(ctx, consumergate.Key{
			ConsumerGroup: c.consumerGroups.Build,
			Partition: entityqueue.PartitionIdentity{
				Tenant:       request.Queue,
				PartitionKey: request.ID,
			},
		})
		if err != nil {
			return fmt.Errorf("read build gate: %w", err)
		}

		if !buildGateEntry.Blocked() {
			if result.oldestPendingDispatchAtMs == 0 || admitted.TimestampMs < result.oldestPendingDispatchAtMs {
				result.oldestPendingDispatchAtMs = admitted.TimestampMs
			}
		}
	}

	if request.BuildID == "" {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	build, err := store.GetBuildStore().Get(ctx, request.BuildID)
	if err != nil {
		return fmt.Errorf("load observed build: %w", err)
	}
	if build.RequestID != request.ID {
		return fmt.Errorf("observed build request mismatch")
	}

	status := build.Status
	if !status.IsTerminal() {
		runner, err := c.buildRunners.For(buildrunner.Config{QueueName: request.Queue})
		if err != nil {
			return fmt.Errorf("resolve build runner: %w", err)
		}

		// Stored nonterminal status can outlive CI completion if build-signal polling stalls.
		status, _, err = runner.Status(ctx, entity.BuildID{ID: request.BuildID})
		if err != nil {
			return fmt.Errorf("read live build status: %w", err)
		}
	}

	switch status {
	case entity.BuildStatusAccepted:
		result.queuedBuildCount++

	case entity.BuildStatusRunning:
		result.runningBuildCount++

	case entity.BuildStatusSucceeded, entity.BuildStatusFailed, entity.BuildStatusCancelled:
		completion := requestlog.NewRequestEventLog(request, entity.RequestEventBuildFinished, request.BuildID, nil)
		finished, err := history.Get(ctx, request.ID, completion.ID)
		if errors.Is(err, storage.ErrNotFound) {
			result.unrecordedBuildCompletions++
			return nil
		}
		if err != nil {
			return fmt.Errorf("read build completion: %w", err)
		}
		if finished.Queue != request.Queue || finished.TimestampMs <= 0 {
			return fmt.Errorf("invalid build completion log")
		}
		if result.oldestPendingFinalizationAtMs == 0 || finished.TimestampMs < result.oldestPendingFinalizationAtMs {
			result.oldestPendingFinalizationAtMs = finished.TimestampMs
		}
		return nil

	default:
		return fmt.Errorf("unknown observed build status")
	}

	if triggeredAtMs != 0 && (result.oldestActiveBuildAtMs == 0 || triggeredAtMs < result.oldestActiveBuildAtMs) {
		result.oldestActiveBuildAtMs = triggeredAtMs
	}

	return nil
}
