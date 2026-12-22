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

// Package dlq contains controllers that consume messages from a pipeline stage's
// dead-letter topic and reconcile the affected request into a terminal state.
//
// Background. The consumer framework moves a message to its DLQ after the controller
// for the original topic returns a non-retryable error or exhausts retries on a
// retryable error. Without DLQ reconciliation the affected request would remain stuck
// in a non-terminal state (accepted, processing) forever — a caller gating deployments
// on greenness would see that indistinguishably from "not yet validated" (see
// doc/rfc/stovepipe/workflow.md#fail-closed-on-unprocessable-work).
//
// Reconciliation strategy. Each DLQ topic carries the same payload as its originating
// topic (the queue framework preserves the bytes verbatim under a new `{topic}_dlq`
// name). The DLQ controller decodes that payload to recover the affected request, then
// preserves a recorded terminal build verdict, or transitions it to
// RequestStateFailed — the conservative unsuccessful outcome, which
// whatever records greenness treats as not-green for gating (see entity.RequestState) —
// with an idempotent optimistic-locking write so
// concurrent activity (a late successful pipeline transition) wins cleanly. If the request had
// already been admitted (processing) and was holding a concurrency slot, the
// reconciler also releases it by CAS-decrementing the queue's in_flight_count, per
// doc/rfc/stovepipe/steps/process.md#in_flight_count-integrity.
package dlq

import (
	"context"
	"errors"
	"fmt"

	"github.com/uber/submitqueue/platform/consumer"
	"github.com/uber/submitqueue/stovepipe/core/requestlog"
	"github.com/uber/submitqueue/stovepipe/entity"
	"github.com/uber/submitqueue/stovepipe/extension/storage"
	"go.uber.org/zap"
)

// topicSuffix is appended to a primary topic key to derive the corresponding DLQ topic
// key. The queue extension's DefaultSubscriptionConfig also uses "_dlq" as the DLQ
// topic suffix; keeping both in sync is intentional so a registered DLQ subscription's
// topic name matches the controller's TopicKey().
const topicSuffix = "_dlq"

// TopicKey returns the DLQ topic key for the given primary pipeline topic. It is
// exported so the stovepipe wiring layer can build matching pairs without duplicating
// the suffix literal.
func TopicKey(main consumer.TopicKey) consumer.TopicKey {
	return consumer.TopicKey(string(main) + topicSuffix)
}

// reconcileRequest preserves a recorded build outcome or fails unrecoverable work.
// Slot-release ordering follows doc/rfc/stovepipe/steps/process.md#in_flight_count-integrity.
func reconcileRequest(
	ctx context.Context,
	store storage.Storage,
	materializer requestlog.Materializer,
	logger *zap.SugaredLogger,
	requestID int64,
	reason entity.RequestOutcomeReason,
) error {
	request, err := store.GetRequestStore().Get(ctx, requestID)
	if err != nil {
		if errors.Is(err, storage.ErrNotFound) {
			logger.Warnw("dlq reconcile: request not found, skipping",
				"request_id", entity.FormatRequestID(requestID),
			)
			return nil
		}
		return fmt.Errorf("failed to get request %d: %w", requestID, err)
	}

	if request.State.IsTerminal() {
		if request.State == entity.RequestStateFailed && request.TerminalBuildID == "" {
			return persistRetainedFailureLog(ctx, store, materializer, request, reason)
		}
		if request.State.HasBuildOutcome() && request.TerminalBuildID != "" {
			return persistBuildOutcomeHistory(ctx, store, materializer, request)
		}
		logger.Infow("dlq reconcile: request already terminal, skipping",
			"request_id", entity.FormatRequestID(requestID),
			"state", string(request.State),
		)
		return nil
	}

	if request.BuildID != "" {
		build, err := store.GetBuildStore().Get(ctx, request.BuildID)
		if err != nil && !errors.Is(err, storage.ErrNotFound) {
			return fmt.Errorf("failed to get build %s: %w", request.BuildID, err)
		}
		if err == nil {
			if build.ID != request.BuildID || build.RequestID != request.ID {
				return fmt.Errorf("build %s does not belong to request %s", request.BuildID, request.ID)
			}
			if build.Status.IsTerminal() {
				return reconcileBuildOutcome(ctx, store, materializer, logger, request, build, reason)
			}
		}
	}

	if request.State == entity.RequestStateProcessing {
		if err := releaseSlot(ctx, store, logger, request.Queue); err != nil {
			return fmt.Errorf("failed to release queue slot for request %d: %w", requestID, err)
		}
	}

	updated := request
	updated.State = entity.RequestStateFailed
	updated.OutcomeReason = reason
	newVersion := request.Version + 1
	if err := store.GetRequestStore().Update(ctx, updated, request.Version, newVersion); err != nil {
		return fmt.Errorf("failed to update request %d state to failed: %w", requestID, err)
	}
	updated.Version = newVersion
	if err := persistFailureLog(ctx, store, materializer, updated, reason); err != nil {
		return err
	}
	logger.Infow("dlq reconcile: request forced terminal failed",
		"request_id", entity.FormatRequestID(requestID),
		"previous_state", string(request.State),
	)
	return nil
}

func reconcileBuildOutcome(ctx context.Context, store storage.Storage, materializer requestlog.Materializer, logger *zap.SugaredLogger, request entity.Request, build entity.Build, fallbackReason entity.RequestOutcomeReason) error {
	var state entity.RequestState
	switch build.Status {
	case entity.BuildStatusSucceeded:
		state = entity.RequestStateSucceeded
	case entity.BuildStatusFailed:
		state = entity.RequestStateFailed
	case entity.BuildStatusCancelled:
		state = entity.RequestStateCancelled
	default:
		return fmt.Errorf("build %s has no terminal outcome to reconcile", build.ID)
	}

	if request.State.IsTerminal() {
		if request.State == entity.RequestStateFailed && request.TerminalBuildID == "" {
			return persistRetainedFailureLog(ctx, store, materializer, request, fallbackReason)
		}
		if request.State != state || request.TerminalBuildID != build.ID {
			return nil
		}
	} else {
		if request.State != entity.RequestStateProcessing {
			return fmt.Errorf("request %s has no admitted validation to reconcile", request.ID)
		}
		// Release before the terminal CAS, matching reconcileRequest's cross-entity ordering.
		if err := releaseSlot(ctx, store, logger, request.Queue); err != nil {
			return fmt.Errorf("failed to release queue slot for request %s: %w", request.ID, err)
		}
		updated := request
		updated.State = state
		updated.TerminalBuildID = build.ID
		updated.OutcomeReason = buildOutcomeReason(state)
		newVersion := request.Version + 1
		if err := store.GetRequestStore().Update(ctx, updated, request.Version, newVersion); err != nil {
			return fmt.Errorf("failed to reconcile request %s with build %s: %w", request.ID, build.ID, err)
		}
		updated.Version = newVersion
		request = updated
	}

	return persistBuildOutcomeHistory(ctx, store, materializer, request)
}

func persistBuildOutcomeHistory(ctx context.Context, store storage.Storage, materializer requestlog.Materializer, request entity.Request) error {
	finished := requestlog.NewRequestEventLog(
		request,
		entity.RequestEventBuildFinished,
		request.TerminalBuildID,
		map[string]string{requestlog.MetadataKeyBuildID: request.TerminalBuildID},
	)
	if err := materializer.PersistLog(ctx, store, finished); err != nil {
		return fmt.Errorf("failed to record build %s completion for request %s: %w", request.TerminalBuildID, request.ID, err)
	}

	log := requestlog.NewRequestStateLog(request, buildOutcomeReason(request.State))
	log.Metadata[requestlog.MetadataKeyBuildID] = request.TerminalBuildID
	if err := materializer.PersistLog(ctx, store, log); err != nil {
		return fmt.Errorf("failed to record build outcome for request %s: %w", request.ID, err)
	}
	return nil
}

func buildOutcomeReason(state entity.RequestState) entity.RequestOutcomeReason {
	switch state {
	case entity.RequestStateSucceeded:
		return entity.RequestOutcomeReasonBuildSucceeded
	case entity.RequestStateFailed:
		return entity.RequestOutcomeReasonBuildFailed
	case entity.RequestStateCancelled:
		return entity.RequestOutcomeReasonBuildCancelled
	default:
		return entity.RequestOutcomeReasonUnknown
	}
}

func persistRetainedFailureLog(ctx context.Context, store storage.Storage, materializer requestlog.Materializer, request entity.Request, reason entity.RequestOutcomeReason) error {
	// A prior reconciler may own the failure reason; repair its retained log rather than replacing it.
	log := requestlog.NewRequestStateLog(request, reason)
	retained, err := store.GetRequestLogStore().Get(ctx, request.ID, log.ID)
	if err == nil {
		return materializer.PersistLog(ctx, store, retained)
	}
	if !errors.Is(err, storage.ErrNotFound) {
		return fmt.Errorf("read retained failed request state: %w", err)
	}
	return persistFailureLog(ctx, store, materializer, request, reason)
}

func persistFailureLog(
	ctx context.Context,
	store storage.Storage,
	materializer requestlog.Materializer,
	request entity.Request,
	reason entity.RequestOutcomeReason,
) error {
	log := requestlog.NewRequestStateLog(request, reason)
	if err := materializer.PersistLog(ctx, store, log); err != nil {
		return fmt.Errorf("failed to record failed state for request %d: %w", request.ID, err)
	}
	return nil
}

// releaseSlot CAS-decrements the queue's in_flight_count, retrying on version
// conflicts, mirroring process.Controller's own CAS-retry loop for queue updates.
func releaseSlot(ctx context.Context, store storage.Storage, logger *zap.SugaredLogger, queueName string) error {
	queueStore := store.GetQueueStore()

	for {
		queueRow, err := queueStore.Get(ctx, queueName)
		if err != nil {
			if errors.Is(err, storage.ErrNotFound) {
				logger.Warnw("dlq reconcile: queue not found, skipping slot release",
					"queue", queueName,
				)
				return nil
			}
			return fmt.Errorf("failed to get queue %s: %w", queueName, err)
		}

		if queueRow.InFlightCount <= 0 {
			logger.Warnw("dlq reconcile: queue in_flight_count already at zero, skipping slot release",
				"queue", queueName,
			)
			return nil
		}

		updated := queueRow
		updated.InFlightCount--
		newVersion := queueRow.Version + 1
		if err := queueStore.Update(ctx, updated, queueRow.Version, newVersion); err != nil {
			if errors.Is(err, storage.ErrVersionMismatch) {
				continue
			}
			return fmt.Errorf("failed to release slot for queue %s: %w", queueName, err)
		}
		logger.Infow("dlq reconcile: released queue slot",
			"queue", queueName,
			"in_flight_count", updated.InFlightCount,
		)
		return nil
	}
}
