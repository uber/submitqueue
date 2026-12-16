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

package dlq

import (
	"context"
	"errors"
	"fmt"

	"github.com/uber-go/tally"
	entityqueue "github.com/uber/submitqueue/platform/base/messagequeue"
	"github.com/uber/submitqueue/platform/consumer"
	"github.com/uber/submitqueue/platform/metrics"
	stovepipemq "github.com/uber/submitqueue/stovepipe/core/messagequeue"
	"github.com/uber/submitqueue/stovepipe/core/requestlog"
	"github.com/uber/submitqueue/stovepipe/entity"
	"github.com/uber/submitqueue/stovepipe/extension/storage"
	"go.uber.org/zap"
)

// _buildSignalOpName is the metric operation name shared by every emit in this file.
const _buildSignalOpName = "buildsignal_dlq"

type buildSignalController struct {
	logger        *zap.SugaredLogger
	metricsScope  tally.Scope
	stores        storage.Factory
	materializer  requestlog.Materializer
	topicKey      consumer.TopicKey
	consumerGroup string
}

// Verify buildSignalController implements consumer.Controller at compile time.
var _ consumer.Controller = (*buildSignalController)(nil)

// NewDLQBuildSignalController creates a DLQ controller for the buildsignal stage's
// dead-letter topic. topicKey is typically
// dlq.TopicKey(stovepipemq.TopicKeyBuildSignal).
func NewDLQBuildSignalController(
	logger *zap.SugaredLogger,
	scope tally.Scope,
	stores storage.Factory,
	materializer requestlog.Materializer,
	topicKey consumer.TopicKey,
	consumerGroup string,
) consumer.Controller {
	name := string(topicKey) + "_controller"
	return &buildSignalController{
		logger:        logger.Named(name),
		metricsScope:  scope.SubScope(name),
		stores:        stores,
		materializer:  materializer,
		topicKey:      topicKey,
		consumerGroup: consumerGroup,
	}
}

// Process reconciles a single DLQ delivery for the buildsignal topic. Returns nil
// to ack (success) or an error to nack (retry) — pair this controller only with a
// consumer wired with errs.AlwaysRetryableProcessor so a transient reconcile
// failure retries instead of dead-lettering the DLQ message itself.
func (c *buildSignalController) Process(ctx context.Context, delivery consumer.Delivery) error {
	msg := delivery.Message()

	sig := &stovepipemq.BuildSignal{}
	if err := stovepipemq.Unmarshal(msg.Payload, sig); err != nil {
		metrics.NamedCounter(c.metricsScope, _buildSignalOpName, "deserialize_errors", 1, metrics.TagsFromContext(ctx)...)
		// Retried rather than acked, for the same deployment-skew reason the
		// process reconciler gives: a newer producer's payload decodes fine once
		// the rollout finishes, and acking here would skip the slot release
		// without saying so.
		return fmt.Errorf("failed to decode dlq payload: %w", err)
	}
	if err := entityqueue.ValidatePayloadQueue(msg, sig.GetQueueName()); err != nil {
		metrics.NamedCounter(c.metricsScope, _buildSignalOpName, "queue_identity_errors", 1, metrics.TagsFromContext(ctx)...)
		return nil
	}
	if sig.Id == "" {
		metrics.NamedCounter(c.metricsScope, _buildSignalOpName, "empty_id_errors", 1, metrics.TagsFromContext(ctx)...)
		return fmt.Errorf("dlq payload decoded to empty build id")
	}

	store, err := c.stores.For(storage.Config{QueueName: sig.GetQueueName()})
	if err != nil {
		metrics.NamedCounter(c.metricsScope, _buildSignalOpName, "storage_resolve_errors", 1, metrics.TagsFromContext(ctx)...)
		// Non-retryable: a missing or unresolvable queue is a malformed message.
		return fmt.Errorf("failed to resolve storage for queue %q: %w", sig.GetQueueName(), err)
	}

	dmeta := delivery.Metadata()
	c.logger.Debugw("dlq message received",
		"build_id", sig.Id,
		"attempt", delivery.Attempt(),
		"dlq_original_topic", dmeta["dlq.original_topic"],
		"dlq_failure_count", dmeta["dlq.failure_count"],
		"dlq_last_error", dmeta["dlq.last_error"],
	)

	build, err := store.GetBuildStore().Get(ctx, sig.Id)
	if err != nil {
		if errors.Is(err, storage.ErrNotFound) {
			// The build row was never written — a crash between Trigger and
			// Create. There is no request to recover from this payload; the build
			// stage's own DLQ handles the request that triggered it.
			c.logger.Warnw("dlq reconcile: build not found, skipping", "build_id", sig.Id)
			metrics.NamedCounter(c.metricsScope, _buildSignalOpName, "build_not_found", 1, metrics.TagsFromContext(ctx)...)
			return nil
		}
		metrics.NamedCounter(c.metricsScope, _buildSignalOpName, "build_store_errors", 1, metrics.TagsFromContext(ctx)...)
		return fmt.Errorf("failed to get build %s: %w", sig.Id, err)
	}

	if build.RequestID == "" {
		// Defensive: a build with no request has nothing to reconcile and no slot
		// to release. Ack it so the DLQ does not grow forever.
		c.logger.Errorw("dlq reconcile: build has empty request id, skipping", "build_id", sig.Id)
		metrics.NamedCounter(c.metricsScope, _buildSignalOpName, "build_missing_request", 1, metrics.TagsFromContext(ctx)...)
		return nil
	}

	if build.Status.IsTerminal() {
		err = c.reconcileTerminalBuild(ctx, store, build, sig.GetQueueName())
	} else {
		err = failRequest(ctx, store, c.materializer, c.logger, build.RequestID, entity.RequestOutcomeReasonBuildPollingExhausted)
	}
	if err != nil {
		metrics.NamedCounter(c.metricsScope, _buildSignalOpName, "reconcile_errors", 1, metrics.TagsFromContext(ctx)...)
		return err
	}

	metrics.NamedCounter(c.metricsScope, _buildSignalOpName, "reconciled", 1, metrics.TagsFromContext(ctx)...)
	return nil
}

func (c *buildSignalController) reconcileTerminalBuild(ctx context.Context, store storage.Storage, build entity.Build, queue string) error {
	request, err := store.GetRequestStore().Get(ctx, build.RequestID)
	if errors.Is(err, storage.ErrNotFound) {
		c.logger.Warnw("dlq reconcile: request not found, skipping", "request_id", build.RequestID)
		return nil
	}
	if err != nil {
		return fmt.Errorf("failed to get request %s: %w", build.RequestID, err)
	}
	if request.Queue != queue {
		return fmt.Errorf("request queue %q does not match build signal queue %q", request.Queue, queue)
	}

	var state entity.RequestState
	var reason entity.RequestOutcomeReason
	switch build.Status {
	case entity.BuildStatusSucceeded:
		state, reason = entity.RequestStateSucceeded, entity.RequestOutcomeReasonBuildSucceeded
	case entity.BuildStatusFailed:
		state, reason = entity.RequestStateFailed, entity.RequestOutcomeReasonBuildFailed
	case entity.BuildStatusCancelled:
		state, reason = entity.RequestStateCancelled, entity.RequestOutcomeReasonBuildCancelled
	}

	if request.State.IsTerminal() {
		if request.State == entity.RequestStateFailed && request.TerminalBuildID == "" {
			return persistRetainedFailureLog(ctx, store, c.materializer, request, entity.RequestOutcomeReasonBuildPollingExhausted)
		}
		if request.State != state || request.TerminalBuildID != build.ID {
			return nil
		}
	} else {
		if request.State != entity.RequestStateProcessing {
			return fmt.Errorf("request %s has no admitted validation to reconcile", request.ID)
		}
		// Release before the terminal CAS, matching failRequest's cross-entity ordering.
		if err := releaseSlot(ctx, store, c.logger, request.Queue); err != nil {
			return fmt.Errorf("failed to release queue slot for request %s: %w", request.ID, err)
		}
		updated := request
		updated.State = state
		updated.TerminalBuildID = build.ID
		updated.OutcomeReason = reason
		newVersion := request.Version + 1
		if err := store.GetRequestStore().Update(ctx, updated, request.Version, newVersion); err != nil {
			return fmt.Errorf("failed to reconcile request %s with build %s: %w", request.ID, build.ID, err)
		}
		updated.Version = newVersion
		request = updated
	}

	log := requestlog.NewRequestStateLog(request, reason)
	log.Metadata[requestlog.MetadataKeyBuildID] = request.TerminalBuildID
	if err := c.materializer.PersistLog(ctx, store, log); err != nil {
		return fmt.Errorf("failed to record build outcome for request %s: %w", request.ID, err)
	}
	return nil
}

// Name returns the controller name for logging and metrics.
func (c *buildSignalController) Name() string {
	return string(c.topicKey)
}

// TopicKey returns the topic key this controller subscribes to.
func (c *buildSignalController) TopicKey() consumer.TopicKey {
	return c.topicKey
}

// ConsumerGroup returns the consumer group for offset tracking.
func (c *buildSignalController) ConsumerGroup() string {
	return c.consumerGroup
}
