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

// Package openissuemetrics collects age snapshots of currently open issues.
package openissuemetrics

import (
	"context"
	"fmt"
	"time"

	"github.com/uber-go/tally"
	"github.com/uber/submitqueue/platform/metrics"
	"github.com/uber/submitqueue/stovepipe/controller/periodicmetrics"
	"github.com/uber/submitqueue/stovepipe/core/trackingprogress"
	"github.com/uber/submitqueue/stovepipe/entity"
	"github.com/uber/submitqueue/stovepipe/extension/storage"
)

const (
	_issuePageSize = 200
	_metricsName   = "openissuemetrics"
)

var _issueAgeBuckets = [...]time.Duration{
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
	scope  tally.Scope
	stores storage.Factory
	now    func() time.Time
}

func NewTask(scope tally.Scope, stores storage.Factory) periodicmetrics.Task {
	return &task{scope: scope, stores: stores, now: time.Now}
}

func (c *task) Observe(ctx context.Context, queue string) error {
	if queue == "" {
		return fmt.Errorf("cannot observe an unnamed queue")
	}

	stores, err := c.stores.For(storage.Config{QueueName: queue})
	if err != nil {
		metrics.NamedCounter(c.scope, _metricsName, "issue_snapshot_storage_errors", 1, metrics.NewTag("queue", queue))
		return fmt.Errorf("resolve issue storage for queue %q: %w", queue, err)
	}
	return c.observeIssues(ctx, queue, stores)
}

type issueAgeSnapshot struct {
	openCount        int
	oldestOpenedAtMs int64
	bucketCounts     [len(_issueAgeBuckets) + 1]int
}

func (s *issueAgeSnapshot) add(openedAtMs int64, age time.Duration) {
	s.openCount++
	if s.oldestOpenedAtMs == 0 || openedAtMs < s.oldestOpenedAtMs {
		s.oldestOpenedAtMs = openedAtMs
	}

	bucket := 0
	for bucket < len(_issueAgeBuckets) && age >= _issueAgeBuckets[bucket] {
		bucket++
	}
	s.bucketCounts[bucket]++
}

func (c *task) observeIssues(ctx context.Context, queue string, stores storage.Storage) (retErr error) {
	queueTag := metrics.NewTag("queue", queue)
	op := metrics.Begin(c.scope.SubScope(_metricsName), "issue_snapshot", metrics.StorageLatencyBuckets, queueTag)
	defer func() { op.Complete(retErr) }()

	pendingAtMs, err := trackingprogress.OldestPendingIssueAnalysis(ctx, stores, queue)
	if err != nil {
		return err
	}

	now := c.now()
	openIssues := stores.GetOpenIssueStore()
	summaries := stores.GetIssueSummaryStore()
	bounds := storage.OpenIssueRange{Limit: _issuePageSize}
	var snapshot issueAgeSnapshot

	for {
		if err := ctx.Err(); err != nil {
			return err
		}

		page, err := openIssues.List(ctx, bounds)
		if err != nil {
			return fmt.Errorf("list open issues for queue %q: %w", queue, err)
		}

		for _, issue := range page {
			if err := ctx.Err(); err != nil {
				return err
			}

			summary, err := summaries.Get(ctx, issue.TaskID, issue.UnitID)
			if err != nil {
				return fmt.Errorf("read open issue summary for queue %q: %w", queue, err)
			}
			if summary.TaskID != issue.TaskID || summary.UnitID != issue.UnitID {
				return fmt.Errorf("open issue disagrees with summary identity for queue %q", queue)
			}
			if err := summary.Validate(); err != nil {
				return fmt.Errorf("invalid open issue summary for queue %q: %w", queue, err)
			}
			if summary.Status != entity.IssueStatusOpen || summary.FirstSeenBuildID != issue.FirstSeenBuildID {
				continue
			}

			age := now.Sub(time.UnixMilli(summary.ChangedAtMs))
			if age < 0 {
				metrics.NamedCounter(c.scope, _metricsName, "issue_timestamp_future", 1, queueTag)
				age = 0
			}

			snapshot.add(summary.ChangedAtMs, age)
		}

		if len(page) < bounds.Limit {
			break
		}
		last := page[len(page)-1]
		bounds.After = storage.OpenIssueCursor{TaskID: last.TaskID, UnitID: last.UnitID}
	}

	if err := ctx.Err(); err != nil {
		return err
	}

	c.reportIssueAges(snapshot, queueTag)
	metrics.NamedGauge(c.scope, _metricsName, "oldest_pending_tracking_timestamp_seconds", float64(pendingAtMs)/1000, queueTag)
	metrics.NamedGauge(c.scope, _metricsName, "issue_snapshot_timestamp_seconds", float64(c.now().UnixMilli())/1000, queueTag)
	return nil
}

func (c *task) reportIssueAges(snapshot issueAgeSnapshot, queueTag metrics.Tag) {
	metrics.NamedGauge(c.scope, _metricsName, "open_issues", float64(snapshot.openCount), queueTag)
	metrics.NamedGauge(c.scope, _metricsName, "oldest_open_issue_timestamp_seconds", float64(snapshot.oldestOpenedAtMs)/1000, queueTag)

	lower := time.Duration(0)
	for bucket := 0; bucket <= len(_issueAgeBuckets); bucket++ {
		label := lower.String() + "_plus"
		if bucket < len(_issueAgeBuckets) {
			upper := _issueAgeBuckets[bucket]
			label = lower.String() + "_to_" + upper.String()
			lower = upper
		}
		metrics.NamedGauge(c.scope, _metricsName, "open_issues_by_age", float64(snapshot.bucketCounts[bucket]),
			queueTag, metrics.NewTag("age_bucket", label))
	}
}
