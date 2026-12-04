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

	"github.com/uber/submitqueue/stovepipe/entity"
	"github.com/uber/submitqueue/stovepipe/extension/storage"
)

func repairBrokenProjectIndex(
	ctx context.Context,
	stores storage.Storage,
	before, after entity.ProjectSummary,
) error {
	if before.Degree == entity.DegreeGreen && after.Degree == entity.DegreeGreen {
		return nil
	}
	project := after.Project
	previousRequestID := before.RequestID
	summaries := stores.GetProjectSummaryStore()
	index := stores.GetBrokenProjectStore()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}

		current, err := summaries.Get(ctx, project)
		if err != nil {
			return fmt.Errorf("read indexed project %q: %w", project, err)
		}

		if err := current.Validate(); err != nil {
			return err
		}

		if current.Project != project {
			return fmt.Errorf("broken-project reference disagrees with summary identity")
		}

		if current.Degree > entity.DegreeGreen {
			entry := entity.BrokenProject{Project: project, RequestID: current.RequestID}
			if err := index.Create(ctx, entry); err != nil && !errors.Is(err, storage.ErrAlreadyExists) {
				return fmt.Errorf("create broken-project reference for %q: %w", project, err)
			}
		}

		if previousRequestID != "" && (previousRequestID != current.RequestID || current.Degree == entity.DegreeGreen) {
			// The exact source key cannot delete a newer observation of this project.
			if err := index.Delete(ctx, entity.BrokenProject{Project: project, RequestID: previousRequestID}); err != nil {
				return fmt.Errorf("delete old broken-project reference for %q: %w", project, err)
			}
		}

		latest, err := summaries.Get(ctx, project)
		if err != nil {
			return fmt.Errorf("recheck indexed project %q: %w", project, err)
		}

		if latest == current {
			return nil
		}

		previousRequestID = current.RequestID
	}
}
