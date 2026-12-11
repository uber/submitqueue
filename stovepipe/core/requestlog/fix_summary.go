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

package requestlog

import (
	"context"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/uber/submitqueue/platform/metrics"
	"github.com/uber/submitqueue/stovepipe/entity"
	"github.com/uber/submitqueue/stovepipe/extension/storage"
)

func (m *materializer) materializeFixSummary(ctx context.Context, stores storage.Storage, log entity.RequestLog) error {
	switch log.Event {
	case entity.RequestEventFixSubmitted, entity.RequestEventFixDispatched, entity.RequestEventFixAvailable:
	default:
		return nil
	}
	executorID, fixID := log.Metadata[MetadataKeyExecutorID], log.Metadata[MetadataKeyFixID]
	if executorID == "" || fixID == "" || log.TimestampMs <= 0 ||
		(log.Event == entity.RequestEventFixAvailable && log.Metadata[MetadataKeyChangeURL] == "") {
		return nil
	}
	store := stores.GetFixSummaryStore()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		current, err := store.Get(ctx, log.RequestID, executorID, fixID)
		if storage.IsNotFound(err) {
			initial := entity.FixSummary{RequestID: log.RequestID, ExecutorID: executorID, FixID: fixID, Version: 1}
			next := applyFixMilestone(initial, log)
			if err := store.Create(ctx, next); errors.Is(err, storage.ErrAlreadyExists) {
				continue
			} else if err != nil {
				return fmt.Errorf("create fix milestone projection: %w", err)
			}
			m.recordFixMilestones(log.Queue, entity.FixSummary{}, next)
			return nil
		}
		if err != nil {
			return fmt.Errorf("read fix milestone projection: %w", err)
		}
		next := applyFixMilestone(current, log)
		if next == current {
			return nil
		}
		if current.Version == math.MaxInt32 {
			return fmt.Errorf("fix milestone projection version exhausted")
		}
		if err := store.Update(ctx, next, current.Version, current.Version+1); errors.Is(err, storage.ErrVersionMismatch) {
			continue
		} else if err != nil {
			return fmt.Errorf("update fix milestone projection: %w", err)
		}
		m.recordFixMilestones(log.Queue, current, next)
		return nil
	}
}

func (m *materializer) recordFixMilestones(queue string, before, after entity.FixSummary) {
	tags := []metrics.Tag{metrics.NewTag("queue", queue), metrics.NewTag("executor", after.ExecutorID)}
	if before.SubmittedAtMs == 0 && after.SubmittedAtMs > 0 {
		metrics.NamedCounter(m.scope, "fix", "submitted", 1, tags...)
	}
	if before.AvailableAtMs == 0 && after.AvailableAtMs > 0 {
		metrics.NamedCounter(m.scope, "fix", "available", 1, tags...)
	}
	// Only the writer that completes the pair samples latency; corrections and replays do not.
	if !hasFixLatencyEndpoints(before) && hasFixLatencyEndpoints(after) && after.AvailableAtMs >= after.SubmittedAtMs {
		metrics.NamedHistogram(m.scope, "fix", "submit_to_available", metrics.LongLatencyBuckets, tags...).
			RecordDuration(time.Duration(after.AvailableAtMs-after.SubmittedAtMs) * time.Millisecond)
	}
}

func applyFixMilestone(summary entity.FixSummary, log entity.RequestLog) entity.FixSummary {
	switch log.Event {
	case entity.RequestEventFixSubmitted:
		if summary.SubmittedAtMs == 0 || log.TimestampMs < summary.SubmittedAtMs {
			summary.SubmittedAtMs = log.TimestampMs
		}
	case entity.RequestEventFixDispatched:
		if summary.DispatchedAtMs == 0 || log.TimestampMs < summary.DispatchedAtMs {
			summary.DispatchedAtMs = log.TimestampMs
		}
	case entity.RequestEventFixAvailable:
		url := log.Metadata[MetadataKeyChangeURL]
		if summary.AvailableAtMs == 0 || log.TimestampMs < summary.AvailableAtMs ||
			(log.TimestampMs == summary.AvailableAtMs && url < summary.ChangeURL) {
			summary.AvailableAtMs = log.TimestampMs
			summary.ChangeURL = url
		}
	}
	return summary
}

func hasFixLatencyEndpoints(summary entity.FixSummary) bool {
	return summary.SubmittedAtMs > 0 && summary.AvailableAtMs > 0
}
