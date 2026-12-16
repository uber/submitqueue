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
	"github.com/uber/submitqueue/stovepipe/core/loader"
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

func (c *Controller) updateProjectState(ctx context.Context, store storage.Storage, checkpoint entity.ProjectTrackingState, project string, degree float64, stateSource entity.ProjectStateSource) (entity.ProjectTrackingState, error) {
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

	// The retained observation is the retry source if the summary write is interrupted.
	log, err := retainProjectLog(ctx, store.GetProjectLogStore(),
		newProjectLog(currentSummary, checkpoint.RequestID, project, degree, stateSource, c.nowMs()))
	if err != nil {
		return nextCheckpoint, err
	}
	if err := materializeProjectLogByAcceptance(ctx, store, log); err != nil {
		return nextCheckpoint, err
	}
	if !summaryMissing && currentSummary.RequestID == log.RequestID && currentSummary.Degree == log.Degree {
		return nextCheckpoint, updateBrokenProjectIndex(ctx, store, project)
	}
	nextSummary := projectSummaryFromLog(currentSummary, log)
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
	recordProjectTransition(ctx, c.scope, currentSummary, nextSummary, log.StateSource)
	return nextCheckpoint, updateBrokenProjectIndex(ctx, store, project)
}

func newProjectLog(current entity.ProjectSummary, requestID, project string, degree float64, source entity.ProjectStateSource, nowMs int64) entity.ProjectLog {
	log := entity.ProjectLog{Project: project, RequestID: requestID, Degree: degree, TimestampMs: nowMs,
		StateSource: source, FirstBrokenRequestID: current.FirstBrokenRequestID, BrokenSinceMs: current.BrokenSinceMs}
	if degree != entity.DegreeGreen && (current.Version == 0 || current.Degree == entity.DegreeGreen) {
		log.FirstBrokenRequestID, log.BrokenSinceMs = requestID, nowMs
	}
	return log
}

func retainProjectLog(ctx context.Context, logs storage.ProjectLogStore, log entity.ProjectLog) (entity.ProjectLog, error) {
	if err := log.Validate(); err != nil {
		return entity.ProjectLog{}, err
	}
	if err := logs.Create(ctx, log); err != nil {
		if !errors.Is(err, storage.ErrAlreadyExists) {
			return entity.ProjectLog{}, fmt.Errorf("retain project observation: %w", err)
		}
		retained, err := logs.Get(ctx, log.Project, log.RequestID)
		if err != nil {
			return entity.ProjectLog{}, fmt.Errorf("read retained project observation: %w", err)
		}
		if retained.Project != log.Project || retained.RequestID != log.RequestID {
			return entity.ProjectLog{}, fmt.Errorf("retained project observation has a different identity")
		}
		if err := retained.Validate(); err != nil {
			return entity.ProjectLog{}, err
		}
		return retained, nil
	}
	return log, nil
}

func materializeProjectLogByAcceptance(ctx context.Context, store storage.Storage, log entity.ProjectLog) error {
	request, err := loader.ByID(ctx, log.RequestID, store.GetRequestSummaryStore().Get, "project history request")
	if err != nil {
		return err
	}
	if request.RequestID != log.RequestID || request.AcceptedAtMs <= 0 {
		return fmt.Errorf("project history request has invalid acceptance metadata")
	}
	entry := entity.ProjectLogByAcceptance{
		Project: log.Project, AcceptedAtMs: request.AcceptedAtMs, RequestID: request.RequestID,
	}
	entries := store.GetProjectLogByAcceptanceStore()
	if err := entries.Create(ctx, entry); err != nil && !errors.Is(err, storage.ErrAlreadyExists) {
		return fmt.Errorf("create project log by acceptance entry: %w", err)
	}
	entry.Project = ""
	if err := entries.Create(ctx, entry); err != nil && !errors.Is(err, storage.ErrAlreadyExists) {
		return fmt.Errorf("create project log by acceptance entry with empty project key: %w", err)
	}
	return nil
}

func projectSummaryFromLog(current entity.ProjectSummary, log entity.ProjectLog) entity.ProjectSummary {
	next := entity.ProjectSummary{Project: log.Project, RequestID: log.RequestID, Degree: log.Degree,
		ChangedAtMs: current.ChangedAtMs, FirstBrokenRequestID: log.FirstBrokenRequestID,
		BrokenSinceMs: log.BrokenSinceMs, Version: current.Version + 1}
	if current.Version == 0 || current.Degree != log.Degree {
		next.ChangedAtMs = log.TimestampMs
	}
	if log.Degree == entity.DegreeGreen {
		next.FirstBrokenRequestID, next.BrokenSinceMs = "", 0
	}
	return next
}

func recordProjectTransition(ctx context.Context, scope tally.Scope, before, after entity.ProjectSummary, stateSource entity.ProjectStateSource) {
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
	metrics.NamedCounter(scope, "project_lifecycle", "recovered", 1, metrics.TagsFromContext(ctx, metrics.NewTag("reason", string(stateSource)))...)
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
