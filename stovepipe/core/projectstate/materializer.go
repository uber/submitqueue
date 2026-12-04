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

// Package projectstate materializes current project health from retained facts.
package projectstate

//go:generate mockgen -source=materializer.go -destination=mock/materializer_mock.go -package=mock

import (
	"context"
	"errors"
	"fmt"
	"math"

	"github.com/uber-go/tally"
	"github.com/uber/submitqueue/platform/base/id"
	"github.com/uber/submitqueue/platform/metrics"
	"github.com/uber/submitqueue/stovepipe/entity"
	"github.com/uber/submitqueue/stovepipe/extension/storage"
)

const projectPageSize = 200

// Materializer repairs project summaries and current-broken references from retained facts.
type Materializer interface {
	// MaterializeRequest replays the request's retained facts, including on retries.
	MaterializeRequest(ctx context.Context, stores storage.Storage, request entity.Request) error
}

type materializer struct{ scope tally.Scope }

func NewMaterializer(scope tally.Scope) Materializer {
	return &materializer{scope: scope.SubScope("project_state_materializer")}
}

func (m *materializer) MaterializeRequest(ctx context.Context, stores storage.Storage, request entity.Request) (retErr error) {
	op := metrics.Begin(m.scope, "materialize_request", metrics.LongLatencyBuckets, metrics.TagsFromContext(ctx)...)
	defer func() { op.Complete(retErr) }()
	if err := ctx.Err(); err != nil {
		return err
	}

	if err := id.Validate(request.ID); err != nil {
		return err
	}

	if request.Queue == "" || request.URI == "" {
		return fmt.Errorf("project materialization requires a queue and request URI")
	}

	queue, err := stores.GetQueueStore().Get(ctx, request.Queue)
	if err != nil {
		return fmt.Errorf("read last-green bookmark: %w", err)
	}

	if queue.Name != request.Queue {
		return fmt.Errorf("last-green bookmark belongs to another queue")
	}

	if queue.LastGreenRequestID != "" {
		if err := id.Validate(queue.LastGreenRequestID); err != nil {
			return err
		}
	}

	facts := stores.GetValidationFactStore()
	failures := stores.GetProjectFailureStore()
	afterProject := ""
	for {
		if err := ctx.Err(); err != nil {
			return err
		}

		page, err := facts.ListProjects(ctx, request.URI, afterProject, projectPageSize)
		if err != nil {
			return fmt.Errorf("list retained project facts: %w", err)
		}

		if len(page) == 0 {
			return nil
		}

		for _, fact := range page {
			if fact.RequestID != request.ID || fact.URI != request.URI {
				return fmt.Errorf("project fact does not belong to request")
			}

			if fact.Project == "" || fact.CreatedAt <= 0 || math.IsNaN(fact.Degree) || fact.Degree < entity.DegreeGreen || fact.Degree > entity.DegreeBroken {
				return fmt.Errorf("invalid retained project fact")
			}

			if !fact.IsGreen() {
				entry, err := entity.NewProjectFailure(fact)
				if err != nil {
					return err
				}

				if err := failures.Create(ctx, entry); err != nil && !errors.Is(err, storage.ErrAlreadyExists) {
					return fmt.Errorf("retain project failure: %w", err)
				}
			}

			if err := materializeProjectSummary(ctx, stores, fact, queue.LastGreenRequestID); err != nil {
				return err
			}
		}

		afterProject = page[len(page)-1].Project
	}
}

var _ Materializer = (*materializer)(nil)
