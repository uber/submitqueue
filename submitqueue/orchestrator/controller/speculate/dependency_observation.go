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

package speculate

import (
	"context"
	"crypto/sha256"
	"fmt"
	"slices"
	"time"

	"github.com/uber/submitqueue/platform/base/id"
	"github.com/uber/submitqueue/platform/metrics"
	"github.com/uber/submitqueue/platform/publish"
	"github.com/uber/submitqueue/submitqueue/core/dependencyobservation"
	sqmq "github.com/uber/submitqueue/submitqueue/core/messagequeue"
	"github.com/uber/submitqueue/submitqueue/core/topickey"
	"github.com/uber/submitqueue/submitqueue/entity"
	orchstorage "github.com/uber/submitqueue/submitqueue/orchestrator/extension/storage"
)

// Four fixed slots bound all added work to 144 point reads and four publications.
// Passive snapshot order is unspecified; no rescan or fairness promise is made.
const maxDependencyObservationHeads = 4

func (c *Controller) runAndPublishDependencyObservations(ctx context.Context, store orchstorage.Storage, trigger entity.Batch, cause string) error {
	inFlight, err := c.run(ctx, store, trigger)
	if err != nil {
		return err
	}
	causeFingerprint := fmt.Sprintf("%x", sha256.Sum256([]byte(cause)))
	heads := []string{trigger.ID}
	passiveSlots := min(len(inFlight), maxDependencyObservationHeads-1)
	if omitted := len(inFlight) - passiveSlots; omitted > 0 {
		metrics.NamedCounter(c.metricsScope, opName, "dependency_observation_omitted_slots", int64(omitted), metrics.TagsFromContext(ctx)...)
	}
	for _, batch := range inFlight[:passiveSlots] {
		if !slices.Contains(heads, batch.ID) {
			heads = append(heads, batch.ID)
		}
	}
	for _, headID := range heads {
		if err := ctx.Err(); err != nil {
			return err
		}
		observation, anchor, err := collectBatchDependencies(ctx, store, trigger.Queue, headID)
		if err != nil {
			metrics.NamedCounter(c.metricsScope, opName, "dependency_observation_unavailable", 1, metrics.TagsFromContext(ctx)...)
			c.logger.Warnw("could not collect complete dependency evidence", "batch_id", headID, "error", err)
			continue
		}
		wire := &sqmq.Log{
			Queue: trigger.Queue, RequestId: anchor, TimestampMs: observation.ObservedAtMs,
			Type: string(entity.RequestLogTypeEvent), Event: sqmq.DependencyObservationEvent,
			DependencyObservation: sqmq.BatchDependenciesToProto(observation),
		}
		payload, err := sqmq.Marshal(wire)
		if err != nil {
			return c.attributed(ctx, fmt.Errorf("marshal dependency observation: %w", err), entity.BatchSubject(headID))
		}
		if len(payload) > dependencyobservation.MaxPayloadBytes {
			metrics.NamedCounter(c.metricsScope, opName, "dependency_observation_oversized", 1, metrics.TagsFromContext(ctx)...)
			continue
		}
		err = publish.Message(ctx, c.registry, topickey.TopicKeyLog, publish.MessageParams{
			Tenant: trigger.Queue, PartitionKey: anchor, Payload: payload,
			ID: publish.IntentID(headID, sqmq.DependencyObservationEvent, causeFingerprint, dependencyobservation.Fingerprint(observation)),
		})
		if err != nil {
			return c.attributed(ctx, fmt.Errorf("publish dependency observation: %w", err), entity.BatchSubject(headID))
		}
	}
	return ctx.Err()
}

type batchDependencyInputs struct {
	head         entity.Batch
	paths        entity.SpeculationPathSet
	dependencies []entity.Batch
}

func collectBatchDependencies(ctx context.Context, store orchstorage.Storage, queue, headID string) (entity.BatchDependencies, string, error) {
	startedAt := time.Now().UnixMilli()
	first, err := readBatchDependencyInputs(ctx, store, queue, headID)
	if err != nil {
		return entity.BatchDependencies{}, "", err
	}
	second, err := readBatchDependencyInputs(ctx, store, queue, headID)
	if err != nil {
		return entity.BatchDependencies{}, "", err
	}
	observation := second.observation(startedAt)
	if dependencyobservation.Fingerprint(first.observation(0)) != dependencyobservation.Fingerprint(second.observation(0)) {
		return entity.BatchDependencies{}, "", fmt.Errorf("dependency inputs changed")
	}
	if err := dependencyobservation.Validate(observation); err != nil {
		return entity.BatchDependencies{}, "", err
	}
	if err := ctx.Err(); err != nil {
		return entity.BatchDependencies{}, "", err
	}
	return observation, second.head.Contains[0], nil
}

func readBatchDependencyInputs(ctx context.Context, store orchstorage.Storage, queue, headID string) (batchDependencyInputs, error) {
	head, err := store.GetBatchStore().Get(ctx, headID)
	if err != nil {
		return batchDependencyInputs{}, err
	}
	if head.Queue != queue || head.ID != headID || head.Version < 1 || len(head.Contains) == 0 ||
		id.Validate(head.Contains[0]) != nil || len(head.Dependencies) > dependencyobservation.MaxBatches {
		return batchDependencyInputs{}, fmt.Errorf("invalid observation head")
	}
	paths, err := store.GetSpeculationPathSetStore().Get(ctx, headID)
	if err != nil {
		return batchDependencyInputs{}, err
	}
	if paths.Queue != queue || paths.Head != headID || paths.Version < 1 {
		return batchDependencyInputs{}, fmt.Errorf("invalid observation path set")
	}
	inputs := batchDependencyInputs{head: head, paths: paths}
	seen := make(map[string]struct{}, len(head.Dependencies))
	for _, dependencyID := range head.Dependencies {
		if dependencyID == headID || id.Validate(dependencyID) != nil {
			return batchDependencyInputs{}, fmt.Errorf("invalid dependency identity")
		}
		if _, duplicate := seen[dependencyID]; duplicate {
			return batchDependencyInputs{}, fmt.Errorf("duplicate dependency identity")
		}
		seen[dependencyID] = struct{}{}
		dependency, err := store.GetBatchStore().Get(ctx, dependencyID)
		if err != nil {
			return batchDependencyInputs{}, err
		}
		if dependency.ID != dependencyID || dependency.Queue != queue || dependency.Version < 1 {
			return batchDependencyInputs{}, fmt.Errorf("invalid dependency snapshot")
		}
		inputs.dependencies = append(inputs.dependencies, dependency)
	}
	return inputs, nil
}

func (inputs batchDependencyInputs) observation(startedAt int64) entity.BatchDependencies {
	result := entity.BatchDependencies{
		Queue: inputs.head.Queue, BatchID: inputs.head.ID, HeadState: inputs.head.State,
		HeadVersion: inputs.head.Version, PathSetVersion: inputs.paths.Version,
		ObservedAtMs: startedAt, State: entity.DependencyObservationUnavailable,
	}
	for _, dependency := range inputs.dependencies {
		result.DependencyVersions = append(result.DependencyVersions, entity.BatchDependencyVersion{BatchID: dependency.ID, Version: dependency.Version})
	}
	if inputs.head.State != entity.BatchStateSpeculating {
		result.State = entity.DependencyObservationNotReported
		return result
	}
	if len(inputs.paths.Paths) > dependencyobservation.MaxPaths {
		return result
	}
	state, path := ObservedDependencyWait(inputs.head, inputs.paths, inputs.dependencies)
	result.State = state
	if state != entity.DependencyObservationWaiting {
		return result
	}
	seen := make(map[string]struct{})
	for _, dependency := range inputs.dependencies {
		if dependency.State.IsTerminal() {
			continue
		}
		if len(dependency.Contains) == 0 || len(dependency.Contains) > dependencyobservation.MaxLinks {
			result.State, result.Dependencies = entity.DependencyObservationUnavailable, nil
			return result
		}
		for _, requestID := range dependency.Contains {
			if id.Validate(requestID) != nil || len(result.Dependencies) == dependencyobservation.MaxLinks {
				result.State, result.Dependencies = entity.DependencyObservationUnavailable, nil
				return result
			}
			if _, duplicate := seen[requestID]; duplicate {
				result.State, result.Dependencies = entity.DependencyObservationUnavailable, nil
				return result
			}
			seen[requestID] = struct{}{}
			result.Dependencies = append(result.Dependencies, entity.RequestDependency{
				RequestID: requestID, BatchID: dependency.ID, BatchState: dependency.State,
			})
		}
	}
	result.PathID = path.ID()
	return result
}
