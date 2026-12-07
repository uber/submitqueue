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

// Package projecttrack maintains project state and its tracking checkpoints.
package projecttrack

import (
	"context"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/uber-go/tally"
	"github.com/uber/submitqueue/platform/base/id"
	"github.com/uber/submitqueue/platform/metrics"
	"github.com/uber/submitqueue/stovepipe/entity"
	"github.com/uber/submitqueue/stovepipe/extension/storage"
)

var _projectRecoveryBuckets = tally.DurationBuckets{
	time.Minute,
	5 * time.Minute,
	10 * time.Minute,
	15 * time.Minute,
	30 * time.Minute,
	45 * time.Minute,
	time.Hour,
	2 * time.Hour,
	4 * time.Hour,
	8 * time.Hour,
	12 * time.Hour,
	24 * time.Hour,
	48 * time.Hour,
	7 * 24 * time.Hour,
	14 * 24 * time.Hour,
	30 * 24 * time.Hour,
}

func (c *Controller) updateProjectState(ctx context.Context, store storage.Storage, checkpoint entity.ProjectTrackingState, project string, degree float64, stateSource string) (entity.ProjectTrackingState, error) {
	if err := ctx.Err(); err != nil {
		return checkpoint, err
	}

	summaries := store.GetProjectSummaryStore()
	currentSummary, err := summaries.Get(ctx, project)
	summaryMissing := errors.Is(err, storage.ErrNotFound)
	if err != nil && !summaryMissing {
		return checkpoint, fmt.Errorf("read project summary: %w", err)
	}
	if !summaryMissing {
		if err := currentSummary.Validate(); err != nil {
			return checkpoint, err
		}

		order, err := id.Compare(checkpoint.RequestID, currentSummary.RequestID)
		if err != nil {
			return checkpoint, err
		}
		if order < 0 {
			return checkpoint, fmt.Errorf("project summary has a newer request: %w", storage.ErrVersionMismatch)
		}
	}

	nextCheckpoint := checkpoint
	nextCheckpoint.CursorProject = project
	// The post-read checkpoint fences paused writers before another worker can advance.
	nextCheckpoint, err = saveCheckpoint(ctx, store.GetProjectTrackingStore(), nextCheckpoint)
	if err != nil {
		return checkpoint, err
	}

	if summaryMissing && checkpoint.Phase == entity.ProjectTrackingPhaseFinalizing {
		return nextCheckpoint, updateBrokenProjectIndex(ctx, store, project)
	}
	if !summaryMissing && currentSummary.RequestID == checkpoint.RequestID && currentSummary.Degree == degree {
		return nextCheckpoint, updateBrokenProjectIndex(ctx, store, project)
	}
	if currentSummary.Version == math.MaxInt32 {
		return nextCheckpoint, fmt.Errorf("project summary version exhausted")
	}

	nextSummary := currentSummary
	nextSummary.Project = project
	nextSummary.RequestID = checkpoint.RequestID
	nextSummary.Degree = degree
	nextSummary.Version = currentSummary.Version + 1
	if summaryMissing || currentSummary.Degree != degree {
		nextSummary.ChangedAtMs = c.nowMs()
	}
	if degree == entity.DegreeGreen {
		nextSummary.FirstBrokenRequestID, nextSummary.BrokenSinceMs = "", 0
	} else if summaryMissing || currentSummary.Degree == entity.DegreeGreen {
		nextSummary.FirstBrokenRequestID, nextSummary.BrokenSinceMs = checkpoint.RequestID, nextSummary.ChangedAtMs
	}
	if summaryMissing {
		err = summaries.Create(ctx, nextSummary)
	} else {
		err = summaries.Update(ctx, nextSummary, currentSummary.Version, nextSummary.Version)
	}
	if errors.Is(err, storage.ErrAlreadyExists) {
		err = storage.ErrVersionMismatch
	}
	if err != nil {
		return nextCheckpoint, fmt.Errorf("update project summary: %w", err)
	}
	recordProjectTransition(ctx, c.scope, currentSummary, nextSummary, stateSource)
	return nextCheckpoint, updateBrokenProjectIndex(ctx, store, project)
}

func recordProjectTransition(ctx context.Context, scope tally.Scope, before, after entity.ProjectSummary, stateSource string) {
	wasBroken := before.Version != 0 && before.Degree != entity.DegreeGreen
	isBroken := after.Degree != entity.DegreeGreen
	if wasBroken == isBroken {
		return
	}
	tags := metrics.TagsFromContext(ctx)
	if isBroken {
		metrics.NamedCounter(scope, "project_lifecycle", "broke", 1, tags...)
		return
	}
	metrics.NamedCounter(scope, "project_lifecycle", "recovered", 1, metrics.TagsFromContext(ctx, metrics.NewTag("reason", stateSource))...)
	elapsed := max(time.UnixMilli(after.ChangedAtMs).Sub(time.UnixMilli(before.BrokenSinceMs)), 0)
	metrics.NamedHistogram(scope, "project_lifecycle", "time_to_recovery", _projectRecoveryBuckets, tags...).RecordDuration(elapsed)
}

func updateBrokenProjectIndex(ctx context.Context, store storage.Storage, project string) error {
	summaryStore, indexStore := store.GetProjectSummaryStore(), store.GetBrokenProjectStore()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}

		summary, err := summaryStore.Get(ctx, project)
		summaryMissing := errors.Is(err, storage.ErrNotFound)
		if err != nil && !summaryMissing {
			return fmt.Errorf("read indexed project summary: %w", err)
		}
		if !summaryMissing {
			if err := summary.Validate(); err != nil {
				return err
			}
		}

		indexEntry, err := indexStore.Get(ctx, project)
		indexEntryMissing := errors.Is(err, storage.ErrNotFound)
		if err != nil && !indexEntryMissing {
			return fmt.Errorf("read broken project reference: %w", err)
		}
		switch {
		case summaryMissing:
			if indexEntryMissing {
				return nil
			}
			if _, err := indexStore.Delete(ctx, indexEntry); err != nil {
				return fmt.Errorf("remove orphaned broken project reference: %w", err)
			}
		case summary.Degree == entity.DegreeGreen:
			if indexEntryMissing {
				return nil
			}
			requestOrder, err := id.Compare(indexEntry.FirstBrokenRequestID, summary.RequestID)
			if err != nil {
				return err
			}
			if requestOrder > 0 {
				return nil
			}
			if _, err := indexStore.Delete(ctx, indexEntry); err != nil {
				return fmt.Errorf("remove broken project reference: %w", err)
			}
		case indexEntryMissing:
			desiredEntry := entity.BrokenProject{
				Project:              project,
				FirstBrokenRequestID: summary.FirstBrokenRequestID,
			}
			if err := indexStore.Create(ctx, desiredEntry); err != nil && !errors.Is(err, storage.ErrAlreadyExists) {
				return fmt.Errorf("create broken project reference: %w", err)
			}
		default:
			openingOrder, err := id.Compare(indexEntry.FirstBrokenRequestID, summary.FirstBrokenRequestID)
			if err != nil {
				return err
			}
			if openingOrder >= 0 {
				return nil
			}

			desiredEntry := entity.BrokenProject{
				Project:              project,
				FirstBrokenRequestID: summary.FirstBrokenRequestID,
			}
			if _, err := indexStore.Replace(ctx, desiredEntry, indexEntry.FirstBrokenRequestID); err != nil {
				return fmt.Errorf("replace broken project reference: %w", err)
			}
		}
	}
}

func saveCheckpoint(ctx context.Context, store storage.ProjectTrackingStore, checkpoint entity.ProjectTrackingState) (entity.ProjectTrackingState, error) {
	if checkpoint.Version == math.MaxInt32 {
		return checkpoint, fmt.Errorf("project tracking version exhausted")
	}

	newVersion := checkpoint.Version + 1
	if err := store.Update(ctx, checkpoint, checkpoint.Version, newVersion); err != nil {
		return checkpoint, fmt.Errorf("checkpoint project tracking: %w", err)
	}
	checkpoint.Version = newVersion
	return checkpoint, nil
}
