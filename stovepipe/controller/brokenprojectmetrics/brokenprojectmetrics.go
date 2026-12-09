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

// Package brokenprojectmetrics collects age snapshots of currently broken projects.
package brokenprojectmetrics

import (
	"context"
	"fmt"
	"time"

	"github.com/uber-go/tally"
	"github.com/uber/submitqueue/platform/metrics"
	"github.com/uber/submitqueue/stovepipe/controller/periodicmetrics"
	"github.com/uber/submitqueue/stovepipe/core/trackingprogress"
	"github.com/uber/submitqueue/stovepipe/entity"
	"github.com/uber/submitqueue/stovepipe/extension/queueconfig"
	"github.com/uber/submitqueue/stovepipe/extension/storage"
)

const (
	_projectPageSize = 200
	_metricsName     = "brokenprojectmetrics"
)

var _brokenProjectAgeBuckets = [...]time.Duration{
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

type task struct {
	scope   tally.Scope
	stores  storage.Factory
	configs queueconfig.Store
	now     func() time.Time
}

func NewTask(scope tally.Scope, stores storage.Factory, configs queueconfig.Store) periodicmetrics.Task {
	return &task{scope: scope, stores: stores, configs: configs, now: time.Now}
}

func (c *task) Observe(ctx context.Context, queue string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if queue == "" {
		return fmt.Errorf("cannot observe an unnamed queue")
	}

	cfg, err := c.configs.Get(ctx, queue)
	if err != nil {
		return fmt.Errorf("load broken-project metrics configuration for queue %q: %w", queue, err)
	}

	queueTag := metrics.NewTag("queue", queue)
	if cfg.Stages.ProjectAnalysis.Enabled {
		stores, err := c.stores.For(storage.Config{QueueName: queue})
		if err != nil {
			metrics.NamedCounter(c.scope, _metricsName, "project_snapshot_storage_errors", 1, queueTag)
			return fmt.Errorf("resolve project storage for queue %q: %w", queue, err)
		}
		if err := c.observeProjects(ctx, queue, stores); err != nil {
			return err
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	enabled := 0.0
	if cfg.Stages.ProjectAnalysis.Enabled {
		enabled = 1
	}
	metrics.NamedGauge(c.scope, _metricsName, "project_analysis_enabled", enabled, queueTag)
	metrics.NamedGauge(c.scope, _metricsName, "project_snapshot_timestamp_seconds", float64(c.now().UnixMilli())/1000, queueTag)
	return nil
}

type brokenProjectSnapshot struct {
	brokenCount         int
	oldestBrokenSinceMs int64
	bucketCounts        [len(_brokenProjectAgeBuckets) + 1]int
}

func (s *brokenProjectSnapshot) add(brokenSinceMs int64, age time.Duration) {
	s.brokenCount++
	if s.oldestBrokenSinceMs == 0 || brokenSinceMs < s.oldestBrokenSinceMs {
		s.oldestBrokenSinceMs = brokenSinceMs
	}

	bucket := 0
	for bucket < len(_brokenProjectAgeBuckets) && age >= _brokenProjectAgeBuckets[bucket] {
		bucket++
	}
	s.bucketCounts[bucket]++
}

func (c *task) observeProjects(ctx context.Context, queue string, stores storage.Storage) (retErr error) {
	queueTag := metrics.NewTag("queue", queue)
	op := metrics.Begin(c.scope.SubScope(_metricsName), "project_snapshot", metrics.StorageLatencyBuckets, queueTag)
	defer func() { op.Complete(retErr) }()

	pendingAtMs, err := trackingprogress.OldestPendingProjectAnalysis(ctx, stores, queue)
	if err != nil {
		return err
	}

	now := c.now()
	brokenProjects := stores.GetBrokenProjectStore()
	summaries := stores.GetProjectSummaryStore()
	bounds := storage.BrokenProjectRange{Limit: _projectPageSize}
	var snapshot brokenProjectSnapshot

	for {
		if err := ctx.Err(); err != nil {
			return err
		}

		page, err := brokenProjects.List(ctx, bounds)
		if err != nil {
			return fmt.Errorf("list broken projects for queue %q: %w", queue, err)
		}

		for _, entry := range page {
			if err := ctx.Err(); err != nil {
				return err
			}

			summary, err := summaries.Get(ctx, entry.Project)
			if err != nil {
				return fmt.Errorf("read broken project summary for queue %q: %w", queue, err)
			}
			if summary.Project != entry.Project {
				return fmt.Errorf("broken project disagrees with summary identity for queue %q", queue)
			}
			if err := summary.Validate(); err != nil {
				return fmt.Errorf("invalid broken project summary for queue %q: %w", queue, err)
			}
			if summary.Degree == entity.DegreeGreen || summary.FirstBrokenRequestID != entry.FirstBrokenRequestID {
				continue
			}

			age := now.Sub(time.UnixMilli(summary.BrokenSinceMs))
			if age < 0 {
				metrics.NamedCounter(c.scope, _metricsName, "project_timestamp_future", 1, queueTag)
				age = 0
			}

			snapshot.add(summary.BrokenSinceMs, age)
		}

		if len(page) < bounds.Limit {
			break
		}
		last := page[len(page)-1]
		bounds.AfterProject = last.Project
	}

	if err := ctx.Err(); err != nil {
		return err
	}

	c.reportProjectAges(snapshot, queueTag)
	metrics.NamedGauge(c.scope, _metricsName, "oldest_pending_tracking_timestamp_seconds", float64(pendingAtMs)/1000, queueTag)
	return nil
}

func (c *task) reportProjectAges(snapshot brokenProjectSnapshot, queueTag metrics.Tag) {
	metrics.NamedGauge(c.scope, _metricsName, "broken_projects", float64(snapshot.brokenCount), queueTag)
	metrics.NamedGauge(c.scope, _metricsName, "oldest_broken_project_timestamp_seconds", float64(snapshot.oldestBrokenSinceMs)/1000, queueTag)

	lower := time.Duration(0)
	for bucket := 0; bucket <= len(_brokenProjectAgeBuckets); bucket++ {
		label := lower.String() + "_plus"
		if bucket < len(_brokenProjectAgeBuckets) {
			upper := _brokenProjectAgeBuckets[bucket]
			label = lower.String() + "_to_" + upper.String()
			lower = upper
		}
		metrics.NamedGauge(c.scope, _metricsName, "broken_projects_by_age", float64(snapshot.bucketCounts[bucket]),
			queueTag, metrics.NewTag("age_bucket", label))
	}
}
