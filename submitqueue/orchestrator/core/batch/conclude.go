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

package batch

import (
	"context"
	"fmt"

	"github.com/uber-go/tally"
	"github.com/uber/submitqueue/platform/consumer"
	"github.com/uber/submitqueue/platform/metrics"
	"github.com/uber/submitqueue/submitqueue/core/topickey"
	"github.com/uber/submitqueue/submitqueue/entity"
	"github.com/uber/submitqueue/submitqueue/extension/storage"
	corerequest "github.com/uber/submitqueue/submitqueue/orchestrator/core/request"
	orchstorage "github.com/uber/submitqueue/submitqueue/orchestrator/extension/storage"
	"go.uber.org/zap"
)

// Failure describes why a batch failed, for its members' terminal logs. It
// travels on the conclude message's metadata, never as durable batch state.
type Failure struct {
	// Reason is the human-readable reason; empty on the landed and cancelled paths.
	Reason string
	// Category classifies the failure; unknown when not classified.
	Category entity.FailureCategory
	// Details holds request log metadata beyond the category, such as conflicting files.
	Details map[string]string
}

// failureDetailKeys maps the conclude metadata a Failure's details may carry to
// the request log metadata key it lands under.
var failureDetailKeys = map[string]string{
	topickey.MetadataKeyConflictingFiles: entity.RequestLogMetadataKeyConflictingFiles,
}

// FailureFromConcludeMetadata reads the Failure a conclude message carries.
func FailureFromConcludeMetadata(metadata map[string]string) Failure {
	failure := Failure{
		Reason:   metadata[topickey.MetadataKeyFailureReason],
		Category: entity.FailureCategory(metadata[topickey.MetadataKeyFailureCategory]),
	}
	for messageKey, logKey := range failureDetailKeys {
		if value := metadata[messageKey]; value != "" {
			if failure.Details == nil {
				failure.Details = map[string]string{}
			}
			failure.Details[logKey] = value
		}
	}
	return failure
}

// ConcludeMetadata encodes the Failure for a conclude message; nil when there is
// no reason, which is the landed and cancelled paths.
func (f Failure) ConcludeMetadata() map[string]string {
	if f.Reason == "" {
		return nil
	}
	metadata := map[string]string{topickey.MetadataKeyFailureReason: f.Reason}
	if f.Category != entity.FailureCategoryUnknown {
		metadata[topickey.MetadataKeyFailureCategory] = string(f.Category)
	}
	for messageKey, logKey := range failureDetailKeys {
		if value := f.Details[logKey]; value != "" {
			metadata[messageKey] = value
		}
	}
	return metadata
}

// stageByBatchState maps each live batch state to the pipeline status its
// members show while the batch is in it.
var stageByBatchState = map[entity.BatchState]entity.RequestStatus{
	entity.BatchStateCreating:    entity.RequestStatusBatching,
	entity.BatchStateCreated:     entity.RequestStatusBatched,
	entity.BatchStateSpeculating: entity.RequestStatusSpeculating,
	entity.BatchStateLanding:     entity.RequestStatusLanding,
}

// Stage returns the pipeline status a batch's members show while it is in
// state, and false for cancelling and the terminal states, which have none.
func Stage(state entity.BatchState) (entity.RequestStatus, bool) {
	stage, ok := stageByBatchState[state]
	return stage, ok
}

// StageConcludeMetadata returns a copy of metadata carrying stage for a conclude
// message, so conclude stamps it on the members' terminal logs.
func StageConcludeMetadata(metadata map[string]string, stage entity.RequestStatus) map[string]string {
	withStage := make(map[string]string, len(metadata)+1)
	for key, value := range metadata {
		withStage[key] = value
	}
	withStage[topickey.MetadataKeyStage] = string(stage)
	return withStage
}

// StageFromConcludeMetadata reads the stage a conclude message carries, or
// entity.RequestStatusUnknown when it carries none.
func StageFromConcludeMetadata(metadata map[string]string) entity.RequestStatus {
	return entity.RequestStatus(metadata[topickey.MetadataKeyStage])
}

// ConcludeBatchRequests reconciles each member with the authoritative terminal batch outcome.
// Matching terminal requests repair their status logs; different terminal winners remain unchanged.
// A missing member or failed write/publish is an error so redelivery retains unfinished work.
// failure applies only to Failed batches, not successful or cancelled outcomes;
// stage, when known, is stamped on every outcome.
func ConcludeBatchRequests(ctx context.Context, store orchstorage.Storage, registry consumer.TopicRegistry, logger *zap.SugaredLogger, scope tally.Scope, batch entity.Batch, failure Failure, stage entity.RequestStatus) error {
	requestState, err := batchStateToRequestState(batch.State)
	if err != nil {
		metrics.NamedCounter(scope, "process", "unexpected_state_errors", 1, metrics.TagsFromContext(ctx)...)
		return fmt.Errorf("unexpected batch state %q for batch %s: %w", batch.State, batch.ID, err)
	}

	if requestState != entity.RequestStateError {
		failure = Failure{}
	}
	base := map[string]string{"batch_id": batch.ID}
	for key, value := range failure.Details {
		base[key] = value
	}
	if stage != entity.RequestStatusUnknown {
		base[entity.RequestLogMetadataKeyStage] = string(stage)
	}
	metadata := entity.FailureCategoryMetadata(base, failure.Category)
	for _, requestID := range batch.Contains {
		res, err := corerequest.TerminateRequest(ctx, store, registry, requestID, requestState, failure.Reason, metadata)
		if err != nil {
			metrics.NamedCounter(scope, "process", "terminate_errors", 1, metrics.TagsFromContext(ctx)...)
			return fmt.Errorf("failed to terminate request %s for batch %s: %w", requestID, batch.ID, err)
		}

		switch res.Outcome {
		case corerequest.TerminationOutcomeSuccess:
			logger.Debugw("updated request state",
				"batch_id", batch.ID,
				"request_id", requestID,
				"new_state", string(res.AfterState),
			)
		case corerequest.TerminationOutcomeAlreadyInTargetState:
			metrics.NamedCounter(scope, "process", "already_reconciled", 1, metrics.TagsFromContext(ctx)...)
		case corerequest.TerminationOutcomeDiverged:
			logger.Warnw("request already in different terminal state, skipping reconcile",
				"batch_id", batch.ID,
				"request_id", requestID,
				"expected_state", string(requestState),
				"actual_state", string(res.BeforeState),
			)
			metrics.NamedCounter(scope, "process", "terminal_state_divergence", 1, metrics.TagsFromContext(ctx)...)
		case corerequest.TerminationOutcomeNotFound:
			metrics.NamedCounter(scope, "process", "request_store_errors", 1, metrics.TagsFromContext(ctx)...)
			return fmt.Errorf("failed to get request %s for batch %s: %w", requestID, batch.ID, storage.ErrNotFound)
		}
	}

	return nil
}

// batchStateToRequestState maps a terminal batch state to the corresponding request state.
func batchStateToRequestState(state entity.BatchState) (entity.RequestState, error) {
	switch state {
	case entity.BatchStateSucceeded:
		return entity.RequestStateLanded, nil
	case entity.BatchStateFailed:
		return entity.RequestStateError, nil
	case entity.BatchStateCancelled:
		return entity.RequestStateCancelled, nil
	default:
		return entity.RequestStateUnknown, fmt.Errorf("non-terminal batch state: %s", state)
	}
}
