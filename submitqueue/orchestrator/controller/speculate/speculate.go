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

package speculate

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/uber-go/tally"
	"github.com/uber/submitqueue/platform/base/failure"
	entityqueue "github.com/uber/submitqueue/platform/base/messagequeue"
	"github.com/uber/submitqueue/platform/consumer"
	"github.com/uber/submitqueue/platform/errs"
	"github.com/uber/submitqueue/platform/metrics"
	"github.com/uber/submitqueue/platform/publish"
	sqmq "github.com/uber/submitqueue/submitqueue/core/messagequeue"
	"github.com/uber/submitqueue/submitqueue/core/topickey"
	"github.com/uber/submitqueue/submitqueue/entity"
	"github.com/uber/submitqueue/submitqueue/extension/speculation/speculator"
	storage "github.com/uber/submitqueue/submitqueue/extension/storage"
	corebatch "github.com/uber/submitqueue/submitqueue/orchestrator/core/batch"
	corerequest "github.com/uber/submitqueue/submitqueue/orchestrator/core/request"
	orchstorage "github.com/uber/submitqueue/submitqueue/orchestrator/extension/storage"
	"go.uber.org/zap"
)

// Controller handles speculate queue messages: each one is a dirty signal
// naming a batch whose queue should be re-planned. The package doc has the
// full model; Process below is the entry point.
type Controller struct {
	logger        *zap.SugaredLogger
	metricsScope  tally.Scope
	stores        orchstorage.Factory
	speculators   speculator.Factory
	registry      consumer.TopicRegistry
	topicKey      consumer.TopicKey
	consumerGroup string

	coverage       runCoverage
	landDispatched landDispatches
}

// Verify Controller implements consumer.Controller interface at compile time.
var _ consumer.Controller = (*Controller)(nil)

// opName is the metric operation name shared by every emit in this package.
const opName = "process"

// NewController creates a new speculate controller for the orchestrator.
func NewController(
	logger *zap.SugaredLogger,
	scope tally.Scope,
	stores orchstorage.Factory,
	speculators speculator.Factory,
	registry consumer.TopicRegistry,
	topicKey consumer.TopicKey,
	consumerGroup string,
) *Controller {
	return &Controller{
		logger:        logger.Named("speculate_controller"),
		metricsScope:  scope.SubScope("speculate_controller"),
		stores:        stores,
		speculators:   speculators,
		registry:      registry,
		topicKey:      topicKey,
		consumerGroup: consumerGroup,
	}
}

// Process re-plans the triggering batch's queue. The run does almost all of
// the work — see run.go — and the message's own batch matters in only two
// places on the way in:
//
//   - Created: the batch is admitted first, which makes it visible to the
//     Speculator (proposals may only target Speculating heads). Reaching an
//     outcome on it in the same run is safe: a land needs a passed path, and
//     a head admitted this instant has no paths at all.
//   - Already terminal: its conclude publish is repeated while a member
//     request is still unreconciled, in case a previous one was lost, and the
//     run that follows is how dependents learn of an outcome no run has seen
//     yet (a batch finalized by another stage, e.g. the land signal recording
//     a landed push, was never seen breaking the paths that bet against it).
//
// Everything else — funding paths, cancelling broken ones, driving a
// cancellation to terminal, reaching outcomes — happens inside the run, which
// covers this batch along with the rest of its queue. A signal received before
// a run that changed nothing began reading is acked without another.
// Returns nil to ack (success), or error to nack (retry).
func (c *Controller) Process(ctx context.Context, delivery consumer.Delivery) error {
	msg := delivery.Message()

	bid, err := sqmq.UnmarshalBatchID(c.topicKey, msg.Payload)
	if err != nil {
		metrics.NamedCounter(c.metricsScope, opName, "deserialize_errors", 1, metrics.TagsFromContext(ctx)...)
		return fmt.Errorf("failed to deserialize batch ID: %w", err)
	}
	if err := entityqueue.ValidatePayloadQueue(msg, bid.Queue); err != nil {
		return fmt.Errorf("invalid message identity: %w", err)
	}

	store, err := c.stores.For(orchstorage.Config{QueueName: bid.Queue})
	if err != nil {
		metrics.NamedCounter(c.metricsScope, opName, "storage_resolve_errors", 1, metrics.TagsFromContext(ctx)...)
		// Non-retryable: a missing or unresolvable queue is a malformed message.
		return c.attributed(ctx, fmt.Errorf("failed to resolve storage for queue %q: %w", bid.Queue, err),
			entity.QueueSubject(bid.Queue))
	}

	batch, err := store.GetBatchStore().Get(ctx, bid.ID)
	if err != nil {
		metrics.NamedCounter(c.metricsScope, opName, "storage_errors", 1, metrics.TagsFromContext(ctx)...)
		return c.attributed(ctx, fmt.Errorf("failed to get batch %s: %w", bid.ID, err),
			entity.BatchSubject(bid.ID))
	}

	// The payload's queue must match the batch's authoritative queue; a
	// mismatch is a malformed message. Non-retryable — reject to the DLQ.
	if bid.Queue != "" && bid.Queue != batch.Queue {
		metrics.NamedCounter(c.metricsScope, opName, "queue_mismatch", 1, metrics.TagsFromContext(ctx)...)
		return c.attributed(ctx, fmt.Errorf("payload queue %q does not match queue %q of batch %s", bid.Queue, batch.Queue, batch.ID),
			entity.BatchSubject(batch.ID))
	}

	admitted := false
	switch batch.State {
	case entity.BatchStateCreated:
		if _, err := c.admit(ctx, store, batch); err != nil {
			return err
		}
		admitted = true

	case entity.BatchStateLanding:
		// A Landing batch has left the set finalize walks, so a message naming
		// it is the only thing that will look at it again.
		if c.landDispatched.contains(batch.ID) {
			break
		}
		metrics.NamedCounter(c.metricsScope, opName, "self_heal_landing", 1, metrics.TagsFromContext(ctx)...)
		if err := c.dispatchLand(ctx, batch); err != nil {
			return c.attributed(ctx, err, entity.BatchSubject(batch.ID))
		}

	default:
		if batch.State.IsTerminal() {
			c.landDispatched.remove(batch.ID)
			if err := c.fanoutUnreconciled(ctx, store, batch); err != nil {
				return err
			}
		}
	}

	// Below the repairs above on purpose: they are what a signal published
	// ahead of its own write is for (see recoverable). An admission is a write
	// no run has read, so it always runs.
	if !admitted && c.coverage.covers(batch.Queue, delivery.ReceivedAt()) {
		metrics.NamedCounter(c.metricsScope, opName, "run_coalesced", 1, metrics.TagsFromContext(ctx)...)
		return nil
	}

	readStartMs := time.Now().UnixMilli()
	changed, err := c.run(ctx, store, batch)
	if err != nil {
		return err
	}
	if !changed {
		c.coverage.recordUnchangedRun(batch.Queue, readStartMs)
	}
	return nil
}

// admit moves a batch from Created to Speculating, which is what makes it
// visible to the Speculator as an action target. It returns the batch with
// the new state and version so the caller keeps writing against a current
// copy. Which paths to build for the new head is not decided here — that is
// the run's call, taken over the whole queue rather than one batch at a time.
//
// The members are told before the write, not after. This branch runs only from
// Created, so a redelivery of a message whose transition already committed
// skips admit entirely and would never re-publish a log lost on the way out;
// publishing first means a failure nacks with nothing yet changed, and a crash
// in between re-publishes under the same occurrence and dedupes. The cost is
// that a transition which then loses its compare-and-swap leaves one entry for
// a batch that never speculated, superseded by whatever the winner wrote.
func (c *Controller) admit(ctx context.Context, store orchstorage.Storage, batch entity.Batch) (entity.Batch, error) {
	if err := corerequest.PublishBatchLogs(ctx, c.registry, batch.Queue, batch.Contains,
		entity.RequestStatusSpeculating, batch.ID, map[string]string{"batch_id": batch.ID},
	); err != nil {
		metrics.NamedCounter(c.metricsScope, opName, "request_log_errors", 1, metrics.TagsFromContext(ctx)...)
		return batch, c.attributed(ctx, fmt.Errorf("failed to publish request logs for batch %s: %w", batch.ID, err),
			entity.BatchSubject(batch.ID))
	}

	// Through Transition for the same reason as applyOutcome: the membership
	// record has to leave the created bucket with the batch.
	updated, err := corebatch.Transition(ctx, store, batch, entity.BatchStateSpeculating)
	if err != nil {
		metrics.NamedCounter(c.metricsScope, opName, "storage_errors", 1, metrics.TagsFromContext(ctx)...)
		return batch, c.attributed(ctx, err, entity.BatchSubject(batch.ID))
	}

	metrics.NamedCounter(c.metricsScope, opName, "admitted", 1, metrics.TagsFromContext(ctx)...)
	c.logger.Debugw("admitted batch to speculation",
		"batch_id", updated.ID,
		"queue", updated.Queue,
		"dependencies", updated.Dependencies,
	)
	return updated, nil
}

// fanoutUnreconciled re-sends a terminal batch to conclude, which only
// terminates members, while one is not terminal or is missing.
func (c *Controller) fanoutUnreconciled(ctx context.Context, store orchstorage.Storage, batch entity.Batch) error {
	for _, requestID := range batch.Contains {
		request, err := store.GetRequestStore().Get(ctx, requestID)
		if err != nil && !errors.Is(err, storage.ErrNotFound) {
			metrics.NamedCounter(c.metricsScope, opName, "storage_errors", 1, metrics.TagsFromContext(ctx)...)
			return c.attributed(ctx, fmt.Errorf("failed to get request %s of batch %s: %w", requestID, batch.ID, err),
				entity.BatchSubject(batch.ID))
		}
		if err != nil || !entity.IsRequestStateTerminal(request.State) {
			metrics.NamedCounter(c.metricsScope, opName, "self_heal_terminal", 1, metrics.TagsFromContext(ctx)...)
			return c.fanout(ctx, batch.ID, batch.Queue)
		}
	}
	return nil
}

// fanout re-publishes a terminal batch to conclude, for self-healing when a
// previous publish was lost.
//
// Distinct per publish: this exists precisely because an earlier conclude may
// have gone missing, and the conclude the batch sent when it turned terminal
// is exactly what a stable ID would dedup against.
func (c *Controller) fanout(ctx context.Context, batchID, queue string) error {
	if err := c.publishBatchID(ctx, topickey.TopicKeyConclude, publish.UniqueID(batchID), batchID, queue, queue); err != nil {
		metrics.NamedCounter(c.metricsScope, opName, "publish_errors", 1, metrics.TagsFromContext(ctx)...)
		return c.attributed(ctx, fmt.Errorf("failed to publish to conclude: %w", err),
			entity.BatchSubject(batchID))
	}
	return nil
}

// publishBatchID publishes a batch ID to the topic behind key under msgID,
// stamped with the batch's queue and partitioned by partitionKey.
//
// Callers choose msgID, because this controller publishes for two different
// kinds of reason. A hand-off that happens once in a batch's life — dispatching
// it to land, concluding it — names its cause with publish.IntentID, so a
// redelivery that re-derives the same decision is deduplicated instead of
// enacting it twice. A repeat-until-effective nudge — a dispatch re-sent until
// the build stage records it, a fan-out repeated in case an earlier one was
// lost — has no stable cause to name, since the condition that provokes it is
// unchanged across runs, and takes publish.UniqueID so the queue can never
// swallow the repeat that finally lands.
//
// queue and partitionKey are separate because they answer different questions.
// queue is what the payload asserts the batch belongs to, and the consumer
// resolves its storage from it, so it must always be the real queue. The
// partition key only decides what stays serialized behind what: most publishes
// want the queue, so a queue's batches are processed in order, but the build
// dispatch partitions by batch so heads dispatch in parallel.
func (c *Controller) publishBatchID(ctx context.Context, key consumer.TopicKey, msgID, batchID, queue, partitionKey string) error {
	return c.publishBatchIDWithMetadata(ctx, key, msgID, batchID, queue, partitionKey, nil)
}

// publishBatchIDWithMetadata is publishBatchID with side-band message metadata
// attached to the delivery (nil for none). Used to carry a failed batch's reason
// to conclude without persisting it as batch state.
func (c *Controller) publishBatchIDWithMetadata(ctx context.Context, key consumer.TopicKey, msgID, batchID, queue, partitionKey string, metadata map[string]string) error {
	payload, err := sqmq.MarshalID(key, batchID, queue)
	if err != nil {
		return fmt.Errorf("failed to serialize batch ID: %w", err)
	}
	return publish.Message(ctx, c.registry, key, publish.MessageParams{
		Tenant:       queue,
		ID:           msgID,
		Payload:      payload,
		PartitionKey: partitionKey,
		Metadata:     metadata,
	})
}

// attributed records what a failure was about and counts it by subject type.
//
// It exists because this stage's message names one batch but its work covers
// the whole queue: a run reads every in-flight batch, hands them all to the
// Speculator, and commits outcomes for any of them. So most failures here are
// not about the batch on the message — they are about some other batch, or
// about the queue itself — and a reconciler that assumed otherwise would
// terminate a batch that was never at fault.
//
// Only the attribution is added. Whether the error is retryable stays with the
// classifiers, which read the cause underneath this wrapper unchanged.
func (c *Controller) attributed(ctx context.Context, err error, subjects ...failure.Subject) error {
	for _, s := range subjects {
		metrics.NamedCounter(c.metricsScope, opName, "attributed_failure", 1,
			metrics.TagsFromContext(ctx, metrics.NewTag("subject_type", s.Type))...)
	}
	return errs.Attribute(err, subjects...)
}

// Name returns the controller name for logging and metrics.
func (c *Controller) Name() string {
	return "speculate"
}

// TopicKey returns the topic key this controller subscribes to.
func (c *Controller) TopicKey() consumer.TopicKey {
	return c.topicKey
}

// ConsumerGroup returns the consumer group for offset tracking.
func (c *Controller) ConsumerGroup() string {
	return c.consumerGroup
}
