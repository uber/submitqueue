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

package projecttrack

import (
	"context"
	"errors"
	"fmt"
	"math"

	"github.com/uber/submitqueue/platform/base/id"
	"github.com/uber/submitqueue/stovepipe/entity"
	"github.com/uber/submitqueue/stovepipe/extension/storage"
)

func (c *Controller) applyProject(ctx context.Context, store storage.Storage, progress entity.ProjectTrackingState, project string, degree float64) (entity.ProjectTrackingState, error) {
	if err := ctx.Err(); err != nil {
		return progress, err
	}

	summaries := store.GetProjectSummaryStore()
	current, err := summaries.Get(ctx, project)
	missing := errors.Is(err, storage.ErrNotFound)
	if err != nil && !missing {
		return progress, fmt.Errorf("read project summary: %w", err)
	}
	if !missing {
		if err := current.Validate(); err != nil {
			return progress, err
		}

		order, err := id.Compare(progress.RequestID, current.RequestID)
		if err != nil {
			return progress, err
		}
		if order < 0 {
			return progress, fmt.Errorf("project summary has a newer request: %w", storage.ErrVersionMismatch)
		}
	}

	next := progress
	next.CursorProject = project
	// The post-read checkpoint fences paused writers before another worker can advance.
	next, err = saveProgress(ctx, store.GetProjectTrackingStore(), next)
	if err != nil {
		return progress, err
	}

	if missing && progress.Phase == entity.ProjectTrackingPhaseRecovering {
		return next, reconcileBrokenIndex(ctx, store, project)
	}
	if !missing && current.RequestID == progress.RequestID && current.Degree == degree {
		return next, reconcileBrokenIndex(ctx, store, project)
	}
	if current.Version == math.MaxInt32 {
		return next, fmt.Errorf("project summary version exhausted")
	}

	target := current
	target.Project, target.RequestID, target.Degree = project, progress.RequestID, degree
	target.Version = current.Version + 1
	if missing || current.Degree != degree {
		target.ChangedAtMs = c.nowMs()
	}
	if degree == entity.DegreeGreen {
		target.FirstBrokenRequestID, target.BrokenSinceMs = "", 0
	} else if missing || current.Degree == entity.DegreeGreen {
		target.FirstBrokenRequestID, target.BrokenSinceMs = progress.RequestID, target.ChangedAtMs
	}
	if missing {
		err = summaries.Create(ctx, target)
	} else {
		err = summaries.Update(ctx, target, current.Version, target.Version)
	}
	if errors.Is(err, storage.ErrAlreadyExists) {
		err = storage.ErrVersionMismatch
	}
	if err != nil {
		return next, fmt.Errorf("apply project summary: %w", err)
	}
	return next, reconcileBrokenIndex(ctx, store, project)
}

func reconcileBrokenIndex(ctx context.Context, store storage.Storage, project string) error {
	summaries, broken := store.GetProjectSummaryStore(), store.GetBrokenProjectStore()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}

		summary, err := summaries.Get(ctx, project)
		missing := errors.Is(err, storage.ErrNotFound)
		if err != nil && !missing {
			return fmt.Errorf("read indexed project summary: %w", err)
		}
		if !missing {
			if err := summary.Validate(); err != nil {
				return err
			}
		}

		entry, err := broken.Get(ctx, project)
		noEntry := errors.Is(err, storage.ErrNotFound)
		if err != nil && !noEntry {
			return fmt.Errorf("read broken project reference: %w", err)
		}
		switch {
		case missing || summary.Degree == entity.DegreeGreen:
			if noEntry {
				return nil
			}
			if !missing {
				order, err := id.Compare(entry.FirstBrokenRequestID, summary.RequestID)
				if err != nil {
					return err
				}
				if order > 0 {
					return nil
				}
			}
			if _, err := broken.Delete(ctx, entry); err != nil {
				return fmt.Errorf("remove broken project reference: %w", err)
			}
		case noEntry:
			err := broken.Create(ctx, entity.BrokenProject{Project: project, FirstBrokenRequestID: summary.FirstBrokenRequestID})
			if err != nil && !errors.Is(err, storage.ErrAlreadyExists) {
				return fmt.Errorf("create broken project reference: %w", err)
			}
		default:
			order, err := id.Compare(entry.FirstBrokenRequestID, summary.FirstBrokenRequestID)
			if err != nil {
				return err
			}
			if order >= 0 {
				return nil
			}

			replacement := entity.BrokenProject{Project: project, FirstBrokenRequestID: summary.FirstBrokenRequestID}
			if _, err := broken.Replace(ctx, replacement, entry.FirstBrokenRequestID); err != nil {
				return fmt.Errorf("replace broken project reference: %w", err)
			}
		}
	}
}
