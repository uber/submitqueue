// Copyright (c) 2026 Uber Technologies, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package controller

//go:generate mockgen -destination=mock/request_dependencies_mock.go -package=mock . RequestSummaryController

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/uber-go/tally"
	"github.com/uber/submitqueue/platform/base/id"
	"github.com/uber/submitqueue/platform/metrics"
	shared "github.com/uber/submitqueue/submitqueue/core/dependencyobservation"
	"github.com/uber/submitqueue/submitqueue/entity"
	basestorage "github.com/uber/submitqueue/submitqueue/extension/storage"
	gwstorage "github.com/uber/submitqueue/submitqueue/gateway/extension/storage"
)

const maxDependencyObservationAge = 30 * time.Second

// RequestDependenciesController verifies gateway-owned evidence against public summaries.
type RequestDependenciesController struct {
	summaries RequestSummaryController
	stores    gwstorage.Factory
	scope     tally.Scope
}

// NewRequestDependenciesController constructs a gateway-local, bounded read.
// Hosts enforce per-request visibility through summaries before exposing links.
func NewRequestDependenciesController(summaries RequestSummaryController, stores gwstorage.Factory, scope tally.Scope) *RequestDependenciesController {
	return &RequestDependenciesController{summaries: summaries, stores: stores, scope: scope.SubScope("request_dependencies")}
}

// GetRequestDependencies returns all verified references or none; it never queries orchestration.
func (c *RequestDependenciesController) GetRequestDependencies(ctx context.Context, query entity.GetRequestSummaryByIDRequest) (result entity.RequestDependencies, retErr error) {
	op := metrics.Begin(c.scope, "get", metrics.StorageLatencyBuckets)
	defer func() { op.Complete(retErr) }()
	result = entity.RequestDependencies{Queue: query.Queue, RequestID: query.ID, State: entity.DependencyObservationUnavailable}
	first, err := c.summaries.GetRequestSummaryByID(ctx, query)
	if err != nil {
		return result, err
	}
	if first.Queue != query.Queue || first.RequestID != query.ID || first.Version < 1 {
		return result, nil
	}
	if first.Status != entity.RequestStatusSpeculating {
		result.State = entity.DependencyObservationNotReported
		result.ObservedAtMs = time.Now().UnixMilli()
		return result, nil
	}
	batchID := first.Metadata["batch_id"]
	admissionVersion, err := strconv.ParseInt(first.Metadata[shared.AdmissionVersionMetadata], 10, 32)
	if id.Validate(batchID) != nil || err != nil || admissionVersion < 1 {
		return result, nil
	}
	stores, err := c.stores.For(gwstorage.Config{QueueName: query.Queue})
	if err != nil {
		return result, fmt.Errorf("resolve dependency projection storage: %w", err)
	}
	projection, err := stores.GetBatchDependencyProjectionStore().Get(ctx, batchID)
	if basestorage.IsNotFound(err) {
		return result, nil
	}
	if err != nil {
		return result, fmt.Errorf("read dependency projection: %w", err)
	}
	source := projection.Observation
	if !projection.Coherent || projection.Conflicted || projection.CoordinatesConflicted || source.Queue != query.Queue || source.BatchID != batchID || source.HeadState != entity.BatchStateSpeculating || source.HeadVersion != int32(admissionVersion) || shared.Validate(source) != nil || !freshDependencyObservation(source.ObservedAtMs) {
		return result, nil
	}
	for _, member := range source.Dependencies {
		if member.RequestID == query.ID {
			return result, nil
		}
		summary, err := c.summaries.GetRequestSummaryByID(ctx, entity.GetRequestSummaryByIDRequest{Queue: query.Queue, ID: member.RequestID})
		if ctx.Err() != nil {
			return result, ctx.Err()
		}
		if err != nil || summary.Version < 1 || summary.Queue != query.Queue || summary.RequestID != member.RequestID || !nonterminalDependencySummary(summary.Status) || summary.Metadata["batch_id"] != member.BatchID {
			metrics.NamedCounter(c.scope, "get", "unverified_member", 1, metrics.TagsFromContext(ctx)...)
			return result, nil
		}
	}
	second, err := c.summaries.GetRequestSummaryByID(ctx, query)
	if err != nil {
		return result, err
	}
	if err := ctx.Err(); err != nil {
		return result, err
	}
	if second.Version != first.Version || second.Queue != first.Queue || second.RequestID != first.RequestID || second.Status != entity.RequestStatusSpeculating || second.Metadata["batch_id"] != batchID || second.Metadata[shared.AdmissionVersionMetadata] != first.Metadata[shared.AdmissionVersionMetadata] || !freshDependencyObservation(source.ObservedAtMs) {
		return result, nil
	}
	return entity.RequestDependencies{Queue: query.Queue, RequestID: query.ID, BatchID: batchID, State: source.State, ObservedAtMs: source.ObservedAtMs, PathID: source.PathID, Dependencies: shared.Clone(source).Dependencies}, nil
}

func freshDependencyObservation(observedAt int64) bool {
	now := time.Now().UnixMilli()
	return observedAt > 0 && observedAt <= now && now-observedAt <= maxDependencyObservationAge.Milliseconds()
}

func nonterminalDependencySummary(status entity.RequestStatus) bool {
	switch status {
	case entity.RequestStatusAccepted, entity.RequestStatusStarted, entity.RequestStatusValidating, entity.RequestStatusValidated, entity.RequestStatusBatching, entity.RequestStatusBatched, entity.RequestStatusSpeculating, entity.RequestStatusSpeculated, entity.RequestStatusLanding, entity.RequestStatusCancelling:
		return true
	default:
		return false
	}
}
