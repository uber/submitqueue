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

// Package process holds the process-stage queue controller. It consumes request
// ids from ingest, reloads the Request from storage, coalesces ordinary older heads, and
// admits eligible requests when a build slot is open, registers issue tracking,
// and dispatches the build.
package process

import (
	"context"
	"errors"
	"fmt"
	"math"

	"github.com/uber-go/tally"
	basehook "github.com/uber/submitqueue/api/base/hook"
	entityqueue "github.com/uber/submitqueue/platform/base/messagequeue"
	"github.com/uber/submitqueue/platform/consumer"
	"github.com/uber/submitqueue/platform/errs"
	platformhook "github.com/uber/submitqueue/platform/hook"
	"github.com/uber/submitqueue/platform/metrics"
	"github.com/uber/submitqueue/platform/publish"
	"github.com/uber/submitqueue/stovepipe/core/hookevent"
	"github.com/uber/submitqueue/stovepipe/core/loader"
	stovepipemq "github.com/uber/submitqueue/stovepipe/core/messagequeue"
	"github.com/uber/submitqueue/stovepipe/core/queueconfig"
	"github.com/uber/submitqueue/stovepipe/core/requestlog"
	"github.com/uber/submitqueue/stovepipe/entity"
	queueconfigprovider "github.com/uber/submitqueue/stovepipe/extension/queueconfig"
	"github.com/uber/submitqueue/stovepipe/extension/sourcecontrol"
	"github.com/uber/submitqueue/stovepipe/extension/storage"
	"go.uber.org/zap"
)

// Controller consumes ProcessRequest messages from the process stage, reloads the
// referenced Request from storage, coalesces ordinary older heads, and admits eligible requests when
// a slot is open. Implements consumer.Controller.
type Controller struct {
	logger        *zap.SugaredLogger
	metricsScope  tally.Scope
	stores        storage.Factory
	materializer  requestlog.Materializer
	queueConfigs  queueconfigprovider.Store
	sourceControl sourcecontrol.Factory
	registry      consumer.TopicRegistry
	topicKey      consumer.TopicKey
	consumerGroup string
}

// Verify Controller implements consumer.Controller interface at compile time.
var _ consumer.Controller = (*Controller)(nil)

// _opName is the metric operation name shared by every emit in this file.
const _opName = "process"

// NewController creates a new process controller.
func NewController(
	logger *zap.SugaredLogger,
	scope tally.Scope,
	stores storage.Factory,
	materializer requestlog.Materializer,
	queueConfigs queueconfigprovider.Store,
	sourceControl sourcecontrol.Factory,
	registry consumer.TopicRegistry,
	topicKey consumer.TopicKey,
	consumerGroup string,
) *Controller {
	return &Controller{
		logger:        logger.Named("process_controller"),
		metricsScope:  scope.SubScope("process_controller"),
		stores:        stores,
		materializer:  materializer,
		queueConfigs:  queueConfigs,
		sourceControl: sourceControl,
		registry:      registry,
		topicKey:      topicKey,
		consumerGroup: consumerGroup,
	}
}

// Process reloads the request referenced by the delivery, coalesces older heads,
// and admits the latest when a slot is open. Returns nil to ack (success) or an error to nack (retry).
func (c *Controller) Process(ctx context.Context, delivery consumer.Delivery) error {
	msg := delivery.Message()

	pr := &stovepipemq.ProcessRequest{}
	if err := stovepipemq.Unmarshal(msg.Payload, pr); err != nil {
		metrics.NamedCounter(c.metricsScope, _opName, "deserialize_errors", 1, metrics.TagsFromContext(ctx)...)
		// Non-retryable: a malformed message will never succeed regardless of retries.
		return fmt.Errorf("failed to deserialize process request: %w", err)
	}
	if err := entity.ValidateRequestID(pr.GetId()); err != nil {
		return fmt.Errorf("invalid message identity: %w", err)
	}
	if err := entityqueue.ValidatePayloadQueue(msg, pr.GetQueueName()); err != nil {
		return fmt.Errorf("invalid message identity: %w", err)
	}
	store, err := c.stores.For(storage.Config{QueueName: pr.GetQueueName()})
	if err != nil {
		metrics.NamedCounter(c.metricsScope, _opName, "storage_resolve_errors", 1, metrics.TagsFromContext(ctx)...)
		// Non-retryable: a missing or unresolvable queue is a malformed message.
		return fmt.Errorf("failed to resolve storage for queue %q: %w", pr.GetQueueName(), err)
	}

	request, err := c.loadRequest(ctx, store, pr.Id)
	if err != nil {
		metrics.NamedCounter(c.metricsScope, _opName, "storage_errors", 1, metrics.TagsFromContext(ctx)...)
		return err
	}

	// The payload's queue must match the request's authoritative queue; a
	// mismatch is a malformed message. Non-retryable — reject to the DLQ.
	if pr.GetQueueName() != "" && pr.GetQueueName() != request.Queue {
		metrics.NamedCounter(c.metricsScope, _opName, "queue_mismatch", 1, metrics.TagsFromContext(ctx)...)
		return fmt.Errorf("payload queue %q does not match queue %q of request %d", pr.GetQueueName(), request.Queue, request.ID)
	}

	switch request.State {
	case entity.RequestStateProcessing:
		if err := c.persistAdmissionLogs(ctx, store, request); err != nil {
			return err
		}
		// Announce here as well as at admit: this is the only path a redelivery
		// takes once the transition is durable, so an admit that failed after
		// persisting would otherwise lose the start event for good. The event id
		// is derived from the transition, so a repeat carries the id the first
		// attempt would have and a consumer deduplicates on it.
		if err := c.publishHookEvent(ctx, request, hookevent.NewValidationRepositoryStarted(request)); err != nil {
			return err
		}
		if err := c.publishBuild(ctx, request.ID, request.Queue); err != nil {
			metrics.NamedCounter(c.metricsScope, _opName, "publish_errors", 1, metrics.TagsFromContext(ctx)...)
			return fmt.Errorf("failed to publish request %d to build: %w", request.ID, err)
		}
		return nil
	case entity.RequestStateSuperseded:
		return c.persistStateLog(ctx, store, request, entity.RequestOutcomeReasonSupersededByNewerHead)
	case entity.RequestStateSucceeded, entity.RequestStateFailed, entity.RequestStateCancelled:
		// Terminal: a newer head preempted this request, or its build already finished.
		// A stale redelivery has nothing left to do.
		return nil
	case entity.RequestStateAccepted:
		return c.processAccepted(ctx, store, delivery, request)
	default:
		c.logger.Warnw("ignored request in unexpected state",
			"request_id", entity.FormatRequestID(request.ID),
			"queue", request.Queue,
			"state", string(request.State),
		)
		return nil
	}
}

// processAccepted retains explicit full requests and coalesces ordinary heads before admission.
func (c *Controller) processAccepted(ctx context.Context, store storage.Storage, delivery consumer.Delivery, request entity.Request) error {
	queueRow, err := c.loadQueue(ctx, store, request.Queue)
	if err != nil {
		if !errs.IsRetryable(err) {
			metrics.NamedCounter(c.metricsScope, _opName, "storage_errors", 1, metrics.TagsFromContext(ctx)...)
		}
		return err
	}

	if queueRow.LatestRequestID == 0 {
		c.logger.Infow("latest head awaiting queue.latest_request_id stamp from ingest",
			"request_id", entity.FormatRequestID(request.ID),
			"queue", request.Queue,
			"uri", request.URI,
		)
		return nil
	}

	superseded, err := c.coalesce(ctx, store, &request, queueRow.LatestRequestID)
	if err != nil || superseded {
		return err
	}

	cfg, err := c.queueConfigs.Get(ctx, request.Queue)
	if err != nil {
		return fmt.Errorf("failed to load queue config for %s: %w", request.Queue, err)
	}

	return c.admitRequest(ctx, store, delivery, request, queueRow, cfg)
}

// coalesce returns true when this delivery needs no admission. A full override that wins
// a supersession CAS race is returned through request so admission honors it.
func (c *Controller) coalesce(ctx context.Context, store storage.Storage, request *entity.Request, latestRequestID int64) (bool, error) {
	if request.BuildStrategy == entity.BuildStrategyFull {
		return false, nil
	}
	cmp, err := entity.CompareRequestID(request.ID, latestRequestID)
	if err != nil {
		return false, fmt.Errorf("failed to compare request ids for queue %s: %w", request.Queue, err)
	}
	if cmp >= 0 {
		return false, nil
	}
	*request, err = c.supersedeRequest(ctx, store, *request)
	if err != nil {
		metrics.NamedCounter(c.metricsScope, _opName, "storage_errors", 1, metrics.TagsFromContext(ctx)...)
		return false, err
	}
	if request.State != entity.RequestStateSuperseded {
		return request.State != entity.RequestStateAccepted, nil
	}
	if err := c.persistStateLog(ctx, store, *request, entity.RequestOutcomeReasonSupersededByNewerHead); err != nil {
		return false, err
	}
	metrics.NamedCounter(c.metricsScope, _opName, "superseded", 1, metrics.TagsFromContext(ctx)...)
	c.logger.Debugw("superseded request for newer head",
		"request_id", entity.FormatRequestID(request.ID),
		"queue", request.Queue,
		"latest_request_id", entity.FormatRequestID(latestRequestID),
	)
	return true, nil
}

// admitRequest holds the delivery while the build-slot gate is closed; otherwise it marks the
// request processing, counts its build slot, and publishes it to build.
func (c *Controller) admitRequest(ctx context.Context, store storage.Storage, delivery consumer.Delivery, request entity.Request, queueRow entity.Queue, cfg queueconfig.QueueConfig) error {
	if queueRow.InFlightCount >= cfg.Stages.Process.MaxConcurrent {
		return c.holdForBuildSlot(ctx, delivery, request, queueRow.InFlightCount, cfg.Stages.Process.GateWaitDelayMs)
	}

	strategy, baseURI, err := c.deriveBuildStrategy(ctx, queueRow, request)
	if err != nil {
		return err
	}

	// Retain the decision before publishing tracking, including across admission retries.
	for request.State == entity.RequestStateAccepted && request.ProjectAnalysisEnabled == nil {
		updated := request
		updated.ProjectAnalysisEnabled = &cfg.Stages.ProjectAnalysis.Enabled
		newVersion := request.Version + 1

		err := store.GetRequestStore().Update(ctx, updated, request.Version, newVersion)
		if errors.Is(err, storage.ErrVersionMismatch) {
			request, err = c.loadRequest(ctx, store, request.ID)
			if err != nil {
				return err
			}
			continue
		}
		if err != nil {
			return fmt.Errorf("retain project-analysis setting: %w", err)
		}
		updated.Version = newVersion
		request = updated
	}

	if request.State != entity.RequestStateAccepted {
		return nil
	}

	if err := c.publishIssueTracking(ctx, request); err != nil {
		return err
	}
	if *request.ProjectAnalysisEnabled {
		if err := c.publishProjectTracking(ctx, request); err != nil {
			return err
		}
	}
	// A delayed registration must not admit an older request behind a newer job.
	if queueRow.Version == math.MaxInt32 {
		return fmt.Errorf("queue version exhausted")
	}
	newVersion := queueRow.Version + 1
	err = store.GetQueueStore().Update(ctx, queueRow, queueRow.Version, newVersion)
	if errors.Is(err, storage.ErrVersionMismatch) {
		delivery.Hold(0)
		return nil
	}
	if err != nil {
		return fmt.Errorf("confirm tracking registration before admission: %w", err)
	}
	queueRow.Version = newVersion

	// The request transition is the admit and the count follows it, so a failure between the two
	// writes leaves the count low (over-admission by one) rather than a slot nobody owns (a wedge). The
	// gate is therefore best-effort: two heads that read it open in the same window both pass, and
	// the release paths' zero clamp reconverges a low count. See doc/rfc/stovepipe/steps/process.md
	// (in_flight_count integrity); PR #966's owner-keyed slot set is the exact alternative.
	transitioned, err := c.markProcessing(ctx, store, &request, strategy, baseURI)
	if err != nil || !transitioned {
		return err
	}
	if err := c.claimBuildSlot(ctx, store, queueRow); err != nil {
		return err
	}

	if err := c.persistAdmissionLogs(ctx, store, request); err != nil {
		return err
	}

	if err := c.publishHookEvent(ctx, request, hookevent.NewValidationRepositoryStarted(request)); err != nil {
		return err
	}

	if err := c.publishBuild(ctx, request.ID, request.Queue); err != nil {
		metrics.NamedCounter(c.metricsScope, _opName, "publish_errors", 1, metrics.TagsFromContext(ctx)...)
		return fmt.Errorf("failed to publish request %d to build: %w", request.ID, err)
	}

	metrics.NamedCounter(c.metricsScope, _opName, "admitted", 1,
		metrics.TagsFromContext(ctx, metrics.NewTag("strategy", string(request.BuildStrategy)))...,
	)
	c.logger.Debugw("admitted request to build",
		"request_id", entity.FormatRequestID(request.ID),
		"queue", request.Queue,
		"uri", request.URI,
		"build_strategy", string(request.BuildStrategy),
		"base_uri", request.BaseURI,
	)
	return nil
}

func (c *Controller) persistAdmissionLogs(ctx context.Context, store storage.Storage, request entity.Request) error {
	if err := c.persistStateLog(ctx, store, request, entity.RequestOutcomeReasonUnknown); err != nil {
		return err
	}

	log := requestlog.NewRequestEventLog(request, entity.RequestEventAdmitted, entity.FormatRequestID(request.ID), nil)
	if err := c.materializer.PersistLog(ctx, store, log); err != nil {
		return fmt.Errorf("failed to record admission for request %d: %w", request.ID, err)
	}
	return nil
}

func (c *Controller) persistStateLog(ctx context.Context, store storage.Storage, request entity.Request, reason entity.RequestOutcomeReason) error {
	log := requestlog.NewRequestStateLog(request, reason)
	if err := c.materializer.PersistLog(ctx, store, log); err != nil {
		return fmt.Errorf("failed to record %s state for request %d: %w", request.State, request.ID, err)
	}
	return nil
}

// deriveBuildStrategy chooses the validation scope and baseline from the queue's last-known-good commit.
func (c *Controller) deriveBuildStrategy(ctx context.Context, queueRow entity.Queue, request entity.Request) (strategy entity.BuildStrategy, baseURI string, err error) {
	if request.BuildStrategy == entity.BuildStrategyFull {
		return entity.BuildStrategyFull, "", nil
	}
	if queueRow.LastGreenURI == "" {
		return entity.BuildStrategyFull, "", nil
	}

	sc, err := c.sourceControl.For(sourcecontrol.Config{QueueName: request.Queue})
	if err != nil {
		metrics.NamedCounter(c.metricsScope, _opName, "source_control_errors", 1,
			metrics.TagsFromContext(ctx, metrics.NewTag("stage", "resolve"))...,
		)
		return entity.BuildStrategyUnknown, "", fmt.Errorf("failed to resolve source control for queue %s: %w", request.Queue, err)
	}

	isAncestor, err := sc.IsAncestor(ctx, queueRow.LastGreenURI, request.URI)
	if err != nil {
		if sourcecontrol.IsNotFound(err) {
			metrics.NamedCounter(c.metricsScope, _opName, "strategy_fallbacks", 1,
				metrics.TagsFromContext(ctx, metrics.NewTag("reason", "unknown_ancestry"))...,
			)
			c.logger.Warnw("last-green URI is not in request history; using full build",
				"queue", request.Queue,
				"last_green_uri", queueRow.LastGreenURI,
				"request_uri", request.URI,
			)
			return entity.BuildStrategyFull, "", nil
		}
		metrics.NamedCounter(c.metricsScope, _opName, "source_control_errors", 1,
			metrics.TagsFromContext(ctx, metrics.NewTag("stage", "ancestry"))...,
		)
		return entity.BuildStrategyUnknown, "", fmt.Errorf("failed to check ancestry for queue %s: %w", request.Queue, err)
	}

	if isAncestor {
		return entity.BuildStrategyIncrementalSinceGreen, queueRow.LastGreenURI, nil
	}
	return entity.BuildStrategyFull, "", nil
}

// claimBuildSlot CAS-increments queue.in_flight_count, retrying version conflicts without re-gating
// because the admit is already durable. A hard failure leaves the count low, never high.
func (c *Controller) claimBuildSlot(ctx context.Context, store storage.Storage, queueRow entity.Queue) error {
	queueStore := store.GetQueueStore()

	for {
		updated := queueRow
		updated.InFlightCount = queueRow.InFlightCount + 1
		newVersion := queueRow.Version + 1
		err := queueStore.Update(ctx, updated, queueRow.Version, newVersion)
		if err == nil {
			return nil
		}
		if !errors.Is(err, storage.ErrVersionMismatch) {
			return fmt.Errorf("failed to claim build slot for queue %s: %w", queueRow.Name, err)
		}
		reloaded, getErr := queueStore.Get(ctx, queueRow.Name)
		if getErr != nil {
			return fmt.Errorf("failed to reload queue %s after version mismatch: %w", queueRow.Name, getErr)
		}
		queueRow = reloaded
	}
}

// markProcessing CAS-marks request accepted→processing with strategy and baseURI, reapplied after a reload.
// transitioned is false when another writer already moved the request past accepted; the caller then counts no slot.
func (c *Controller) markProcessing(ctx context.Context, store storage.Storage, request *entity.Request, strategy entity.BuildStrategy, baseURI string) (transitioned bool, err error) {
	reqStore := store.GetRequestStore()

	for {
		if request.State != entity.RequestStateAccepted {
			return false, nil
		}

		updated := *request
		updated.State = entity.RequestStateProcessing
		if request.BuildStrategy == entity.BuildStrategyFull {
			updated.BuildStrategy = entity.BuildStrategyFull
			updated.BaseURI = ""
		} else {
			updated.BuildStrategy = strategy
			updated.BaseURI = baseURI
		}
		newVersion := request.Version + 1
		if err := reqStore.Update(ctx, updated, request.Version, newVersion); err != nil {
			if errors.Is(err, storage.ErrVersionMismatch) {
				got, getErr := reqStore.Get(ctx, request.ID)
				if getErr != nil {
					return false, fmt.Errorf("failed to reload request %d after version mismatch: %w", request.ID, getErr)
				}
				*request = got
				continue
			}
			return false, fmt.Errorf("failed to mark request %d processing: %w", request.ID, err)
		}
		updated.Version = newVersion
		*request = updated
		return true, nil
	}
}

// supersedeRequest returns the canonical row so the log uses the version that won any CAS race.
func (c *Controller) supersedeRequest(ctx context.Context, store storage.Storage, request entity.Request) (entity.Request, error) {
	reqStore := store.GetRequestStore()

	for {
		if request.State != entity.RequestStateAccepted {
			return request, nil
		}
		// A force update can win the CAS while supersession is retrying.
		if request.BuildStrategy == entity.BuildStrategyFull {
			return request, nil
		}

		updated := request
		updated.State = entity.RequestStateSuperseded
		updated.OutcomeReason = entity.RequestOutcomeReasonSupersededByNewerHead
		newVersion := request.Version + 1
		if err := reqStore.Update(ctx, updated, request.Version, newVersion); err != nil {
			if errors.Is(err, storage.ErrVersionMismatch) {
				got, getErr := reqStore.Get(ctx, request.ID)
				if getErr != nil {
					return entity.Request{}, fmt.Errorf("failed to reload request %d after version mismatch: %w", request.ID, getErr)
				}
				request = got
				continue
			}
			return entity.Request{}, fmt.Errorf("failed to supersede request %d: %w", request.ID, err)
		}
		updated.Version = newVersion
		return updated, nil
	}
}

// holdForBuildSlot holds the delivery so the same ProcessRequest redelivers after
// delayMs and the gate is re-checked, without burning MaxAttempts — the partition
// (keyed by queue name) waits with it. delayMs must be positive: a non-positive
// hold would redeliver immediately and hot-loop the gate check.
func (c *Controller) holdForBuildSlot(ctx context.Context, delivery consumer.Delivery, request entity.Request, inFlightCount int32, delayMs int64) error {
	if delayMs <= 0 {
		metrics.NamedCounter(c.metricsScope, _opName, "config_errors", 1, metrics.TagsFromContext(ctx)...)
		return fmt.Errorf("requires a positive gate wait delay for queue %s, got %dms", request.Queue, delayMs)
	}

	delivery.Hold(delayMs)
	c.logger.Debugw("holding request awaiting build slot",
		"request_id", entity.FormatRequestID(request.ID),
		"queue", request.Queue,
		"uri", request.URI,
		"in_flight_count", inFlightCount,
		"delay_ms", delayMs,
	)
	return nil
}

// loadRequest returns the request for id.
func (c *Controller) loadRequest(ctx context.Context, store storage.Storage, id int64) (entity.Request, error) {
	return loader.ByID(ctx, id, store.GetRequestStore().Get, "request")
}

// loadQueue returns the queue row for name.
func (c *Controller) loadQueue(ctx context.Context, store storage.Storage, name string) (entity.Queue, error) {
	return loader.ByID(ctx, name, store.GetQueueStore().Get, "queue")
}

// publishBuild publishes the admitted request ID to the build stage. The build
// controller reloads the Request from storage to read its immutable strategy
// and baseline.
//
// The request ID is the message ID with no cause: a request is admitted to
// build once, so a redelivery that re-admits it is meant to dedup away.
func (c *Controller) publishBuild(ctx context.Context, id int64, queue string) error {
	payload, err := stovepipemq.Marshal(&stovepipemq.BuildRequest{Id: id, QueueName: queue})
	if err != nil {
		return fmt.Errorf("failed to serialize build request: %w", err)
	}

	if err := publish.Message(ctx, c.registry, stovepipemq.TopicKeyBuild, publish.MessageParams{
		Tenant:       queue,
		ID:           publish.IntentID(entity.FormatRequestID(id)),
		Payload:      payload,
		PartitionKey: entity.FormatRequestID(id),
	}); err != nil {
		return fmt.Errorf("failed to publish build request: %w", err)
	}
	return nil
}

func (c *Controller) publishIssueTracking(ctx context.Context, request entity.Request) error {
	payload, err := stovepipemq.Marshal(&stovepipemq.IssueTrack{RequestId: request.ID, QueueName: request.Queue})
	if err != nil {
		return fmt.Errorf("serialize issue tracking registration: %w", err)
	}
	if err := publish.Message(ctx, c.registry, stovepipemq.TopicKeyIssueTrack, publish.MessageParams{
		Tenant: request.Queue, ID: publish.IntentID(entity.FormatRequestID(request.ID), "issues"),
		Payload: payload, PartitionKey: request.Queue,
	}); err != nil {
		return fmt.Errorf("register issue tracking for request %d: %w", request.ID, err)
	}
	return nil
}

func (c *Controller) publishProjectTracking(ctx context.Context, request entity.Request) error {
	payload, err := stovepipemq.Marshal(&stovepipemq.ProjectTrack{RequestId: request.ID, QueueName: request.Queue})
	if err != nil {
		return fmt.Errorf("serialize project tracking registration: %w", err)
	}
	if err := publish.Message(ctx, c.registry, stovepipemq.TopicKeyProjectTrack, publish.MessageParams{
		Tenant: request.Queue, ID: publish.IntentID(entity.FormatRequestID(request.ID), "projects"),
		Payload: payload, PartitionKey: request.Queue,
	}); err != nil {
		return fmt.Errorf("register project tracking for request %d: %w", request.ID, err)
	}
	return nil
}

// publishHookEvent announces a lifecycle transition on the hook topic.
//
// Published only once the transition is durable: the payload names the request
// rather than snapshotting it, so a hook that reloads it must not find a request
// whose strategy and baseline are still unwritten.
//
// Partitioning by request id matches the process topic's own, carrying
// per-request ordering across the seam.
func (c *Controller) publishHookEvent(ctx context.Context, request entity.Request, event *basehook.HookEvent) error {
	if err := platformhook.Publish(ctx, c.registry, request.Queue, event, entity.FormatRequestID(request.ID)); err != nil {
		metrics.NamedCounter(c.metricsScope, _opName, "hook_errors", 1, metrics.TagsFromContext(ctx)...)
		return fmt.Errorf("failed to announce %s for request %d: %w", event.GetType(), request.ID, err)
	}

	metrics.NamedCounter(c.metricsScope, _opName, "hook_events_published", 1,
		metrics.TagsFromContext(ctx, metrics.NewTag("event_type", event.GetType()))...,
	)
	c.logger.Debugw("announced validation event",
		"queue", request.Queue,
		"request_id", entity.FormatRequestID(request.ID),
		"uri", request.URI,
		"event_type", event.GetType(),
		"event_id", event.GetId(),
	)
	return nil
}

// Name returns the controller name for logging and metrics.
func (c *Controller) Name() string {
	return "process"
}

// TopicKey returns the topic key this controller subscribes to.
func (c *Controller) TopicKey() consumer.TopicKey {
	return c.topicKey
}

// ConsumerGroup returns the consumer group for offset tracking.
func (c *Controller) ConsumerGroup() string {
	return c.consumerGroup
}
