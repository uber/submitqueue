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

// Package trackingprogress observes analysis awaiting ordered issue or project tracking.
package trackingprogress

import (
	"context"
	"errors"
	"fmt"

	"github.com/uber/submitqueue/platform/base/id"
	"github.com/uber/submitqueue/stovepipe/core/requestlog"
	"github.com/uber/submitqueue/stovepipe/entity"
	"github.com/uber/submitqueue/stovepipe/extension/storage"
)

const _requestPageSize = 100

// Checkpoint is an ordered boundary shared by the two tracking stages.
type Checkpoint struct {
	// RequestID identifies the current or most recently finished request; empty means no checkpoint.
	RequestID string
	// Finished reports completed or abandoned terminal tracking for RequestID.
	Finished bool
}

// HasProcessed reports whether this request is at or behind the finished boundary.
func (c Checkpoint) HasProcessed(requestID string) (bool, error) {
	if c.RequestID == "" {
		return false, nil
	}
	order, err := id.Compare(requestID, c.RequestID)
	if err != nil {
		return false, err
	}
	return order < 0 || (order == 0 && c.Finished), nil
}

// ReadIssueCheckpoint reads the issue tracker's terminal processing boundary.
func ReadIssueCheckpoint(ctx context.Context, store storage.Storage) (Checkpoint, error) {
	state, err := store.GetIssueTrackingStore().Get(ctx)
	if errors.Is(err, storage.ErrNotFound) {
		return Checkpoint{}, nil
	}
	if err != nil {
		return Checkpoint{}, fmt.Errorf("read issue tracking progress: %w", err)
	}
	if err := state.Validate(); err != nil {
		return Checkpoint{}, err
	}
	return Checkpoint{RequestID: state.RequestID,
		Finished: state.Phase == entity.IssueTrackingPhaseFinalized || state.Phase == entity.IssueTrackingPhaseAbandoned}, nil
}

// ReadProjectCheckpoint reads the project tracker's terminal processing boundary.
func ReadProjectCheckpoint(ctx context.Context, store storage.Storage) (Checkpoint, error) {
	state, err := store.GetProjectTrackingStore().Get(ctx)
	if errors.Is(err, storage.ErrNotFound) {
		return Checkpoint{}, nil
	}
	if err != nil {
		return Checkpoint{}, fmt.Errorf("read project tracking progress: %w", err)
	}
	if err := state.Validate(); err != nil {
		return Checkpoint{}, err
	}
	return Checkpoint{RequestID: state.RequestID,
		Finished: state.Phase == entity.ProjectTrackingPhaseFinalized || state.Phase == entity.ProjectTrackingPhaseAbandoned}, nil
}

// OldestPendingIssueAnalysis returns the oldest unapplied terminal build-analysis timestamp, or zero.
func OldestPendingIssueAnalysis(ctx context.Context, store storage.Storage, queue string) (int64, error) {
	checkpoint, err := ReadIssueCheckpoint(ctx, store)
	if err != nil {
		return 0, err
	}
	return oldestPendingAnalysis(ctx, store, queue, checkpoint, entity.RequestEventBuildAnalysisCompleted)
}

// OldestPendingProjectAnalysis returns the oldest unapplied project-analysis timestamp, or zero.
func OldestPendingProjectAnalysis(ctx context.Context, store storage.Storage, queue string) (int64, error) {
	checkpoint, err := ReadProjectCheckpoint(ctx, store)
	if err != nil {
		return 0, err
	}
	return oldestPendingAnalysis(ctx, store, queue, checkpoint, entity.RequestEventProjectAnalysisCompleted)
}

func oldestPendingAnalysis(ctx context.Context, store storage.Storage, queue string, checkpoint Checkpoint, event entity.RequestEvent) (int64, error) {
	var oldest int64
	after := ""
	for {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		requestIDs, err := store.GetActiveRequestStore().List(ctx, after, _requestPageSize)
		if err != nil {
			return 0, fmt.Errorf("list requests awaiting tracking: %w", err)
		}
		for _, requestID := range requestIDs {
			if err := ctx.Err(); err != nil {
				return 0, err
			}
			processed, err := checkpoint.HasProcessed(requestID)
			if err != nil {
				return 0, err
			}
			if processed {
				continue
			}
			request, err := store.GetRequestStore().Get(ctx, requestID)
			if err != nil {
				return 0, fmt.Errorf("read request awaiting tracking: %w", err)
			}
			if request.Queue != queue {
				return 0, fmt.Errorf("pending tracking request belongs to another queue")
			}
			if !request.State.IsTerminal() || request.TerminalBuildID == "" {
				continue
			}
			if event == entity.RequestEventProjectAnalysisCompleted &&
				request.State != entity.RequestStateSucceeded && request.State != entity.RequestStateFailed {
				continue
			}
			completion := requestlog.NewRequestEventLog(request, event, request.TerminalBuildID, nil)
			retained, err := store.GetRequestLogStore().Get(ctx, requestID, completion.ID)
			if errors.Is(err, storage.ErrNotFound) {
				continue
			}
			if err != nil {
				return 0, fmt.Errorf("read pending tracking analysis: %w", err)
			}
			if retained.Queue != queue || retained.TimestampMs <= 0 {
				return 0, fmt.Errorf("invalid pending tracking analysis")
			}
			if oldest == 0 || retained.TimestampMs < oldest {
				oldest = retained.TimestampMs
			}
		}
		if len(requestIDs) < _requestPageSize {
			return oldest, ctx.Err()
		}
		after = requestIDs[len(requestIDs)-1]
	}
}
