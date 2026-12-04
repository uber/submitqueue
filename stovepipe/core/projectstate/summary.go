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

package projectstate

import (
	"context"
	"errors"
	"fmt"
	"math"

	"github.com/uber/submitqueue/platform/base/id"
	"github.com/uber/submitqueue/stovepipe/entity"
	"github.com/uber/submitqueue/stovepipe/extension/storage"
)

func materializeProjectSummary(
	ctx context.Context,
	stores storage.Storage,
	fact entity.ValidationFact,
	lastGreenRequestID string,
) error {
	summaries := stores.GetProjectSummaryStore()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}

		current, err := summaries.Get(ctx, fact.Project)
		missing := errors.Is(err, storage.ErrNotFound)
		if err != nil && !missing {
			return fmt.Errorf("read project summary: %w", err)
		}

		if !missing {
			if err := current.Validate(); err != nil {
				return err
			}

			if current.Project != fact.Project {
				return fmt.Errorf("project summary identity disagrees with fact")
			}
		}

		next, err := nextProjectSummary(ctx, stores.GetProjectFailureStore(), current, fact, lastGreenRequestID)
		if err != nil {
			return err
		}

		next.Version = current.Version
		if missing {
			next.Version = 1
		}

		if err := next.Validate(); err != nil {
			return err
		}

		if next == current {
			return repairBrokenProjectIndex(ctx, stores, current, next)
		}

		if missing {
			err = summaries.Create(ctx, next)
			if errors.Is(err, storage.ErrAlreadyExists) {
				continue
			}
		} else {
			if current.Version == math.MaxInt32 {
				return fmt.Errorf("project summary version exhausted")
			}

			err = summaries.Update(ctx, next, current.Version, current.Version+1)
			if errors.Is(err, storage.ErrVersionMismatch) {
				continue
			}
		}

		if err != nil {
			return fmt.Errorf("write project summary: %w", err)
		}

		return repairBrokenProjectIndex(ctx, stores, current, next)
	}
}

func nextProjectSummary(
	ctx context.Context,
	failures storage.ProjectFailureStore,
	current entity.ProjectSummary,
	fact entity.ValidationFact,
	repositoryGreenRequestID string,
) (entity.ProjectSummary, error) {
	next := current
	if current.RequestID != "" && current.Degree == entity.DegreeGreen {
		next.LastGreenRequestID = current.RequestID
	}

	useIncoming := current.RequestID == ""
	if !useIncoming {
		order, err := id.Compare(fact.RequestID, current.RequestID)
		if err != nil {
			return entity.ProjectSummary{}, err
		}

		useIncoming = order > 0
		if order == 0 && (fact.Degree != current.Degree || fact.CreatedAt != current.ObservedAtMs) {
			return entity.ProjectSummary{}, fmt.Errorf("project fact conflicts with the same source request")
		}
	}

	if useIncoming {
		next = entity.ProjectSummary{
			Project:            fact.Project,
			Degree:             fact.Degree,
			RequestID:          fact.RequestID,
			ObservedAtMs:       fact.CreatedAt,
			LastGreenRequestID: next.LastGreenRequestID,
		}
	}

	// A late green result can end an old period without replacing a newer failure.
	if fact.IsGreen() {
		if next.LastGreenRequestID == "" {
			next.LastGreenRequestID = fact.RequestID
		} else {
			order, err := id.Compare(fact.RequestID, next.LastGreenRequestID)
			if err != nil {
				return entity.ProjectSummary{}, err
			}

			if order > 0 {
				next.LastGreenRequestID = fact.RequestID
			}
		}
	}

	if next.Degree == entity.DegreeGreen {
		next.FirstBrokenRequestID = ""
		next.BrokenSinceMs = 0
		return next, nil
	}

	afterRequestID := next.LastGreenRequestID
	if repositoryGreenRequestID != "" {
		order, err := id.Compare(next.RequestID, repositoryGreenRequestID)
		if err != nil {
			return entity.ProjectSummary{}, err
		}

		// Repository green supersedes old facts at read time; it is not a project fact.
		if order > 0 {
			if afterRequestID == "" {
				afterRequestID = repositoryGreenRequestID
			} else {
				order, err := id.Compare(repositoryGreenRequestID, afterRequestID)
				if err != nil {
					return entity.ProjectSummary{}, err
				}

				if order > 0 {
					afterRequestID = repositoryGreenRequestID
				}
			}
		}
	}

	first, err := failures.List(ctx, fact.Project, afterRequestID, 1)
	if err != nil {
		return entity.ProjectSummary{}, fmt.Errorf("read broken-period opening: %w", err)
	}

	if len(first) == 0 {
		return entity.ProjectSummary{}, fmt.Errorf("broken project has no retained opening")
	}

	next.FirstBrokenRequestID = first[0].RequestID
	next.BrokenSinceMs = first[0].ObservedAtMs
	return next, nil
}
