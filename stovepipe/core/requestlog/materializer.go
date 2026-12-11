// Copyright (c) 2025 Uber Technologies, Inc.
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

// Package requestlog retains request occurrences and projects request status read models.
package requestlog

//go:generate mockgen -source=materializer.go -destination=mock/materializer_mock.go -package=mock

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/uber-go/tally"

	basehook "github.com/uber/submitqueue/api/base/hook"
	"github.com/uber/submitqueue/platform/consumer"
	"github.com/uber/submitqueue/platform/hook"
	"github.com/uber/submitqueue/platform/metrics"
	"github.com/uber/submitqueue/platform/publish"
	"github.com/uber/submitqueue/stovepipe/entity"
	"github.com/uber/submitqueue/stovepipe/extension/storage"
)

const (
	_occurrenceKindEvent = "event"
	_occurrenceKindState = "state"

	// MetadataKeyBuildID identifies the build associated with a request event.
	MetadataKeyBuildID = "build_id"
	// MetadataKeyFactDegree records the degree established by a validation fact.
	MetadataKeyFactDegree = "fact_degree"
	// MetadataKeyProjectFactCount records how many project facts a completed batch established.
	MetadataKeyProjectFactCount = "project_fact_count"
	// MetadataKeyBrokenProjectFactCount records how many persisted project facts have a nonzero degree.
	MetadataKeyBrokenProjectFactCount = "broken_project_fact_count"
	// MetadataKeyBaseURI records the selected build baseline; an empty value means a full build.
	MetadataKeyBaseURI = "base_uri"
	// MetadataKeyProjectAnalysisEnabled records the request's retained analysis decision.
	MetadataKeyProjectAnalysisEnabled = "project_analysis_enabled"
	// MetadataKeyIssueCount records the issue count at the first retained analysis completion.
	MetadataKeyIssueCount = "issue_count"
	// MetadataKeyValidationComplete confirms usable outcomes for all required validation work.
	// Missing or non-true values do not establish coverage.
	MetadataKeyValidationComplete = "validation_complete"
	// MetadataKeyClosureMode records whether absent issues were reconciled or why closure was suppressed.
	MetadataKeyClosureMode = "closure_mode"
	// MetadataKeyFixID identifies an opaque repair attempt.
	MetadataKeyFixID = "fix_id"
	// MetadataKeyExecutorID identifies the queue-local registered repair backend.
	MetadataKeyExecutorID = "executor_id"
	// MetadataKeyChangeURL identifies the verified change for an availability event.
	MetadataKeyChangeURL = "change_url"
	// MetadataKeyChangeReused indicates the executor identified an existing change.
	MetadataKeyChangeReused = "change_reused"
	// MetadataKeyTaskID identifies the validation task associated with a repair attempt.
	MetadataKeyTaskID = "task_id"
	// MetadataKeyUnitID identifies the validation unit; empty means a task-wide issue.
	MetadataKeyUnitID = "unit_id"
	// MetadataKeyReason is a bounded explanation for a skipped or abandoned operation.
	MetadataKeyReason = "reason"
)

var (
	_projectResultCountBuckets = tally.ValueBuckets{
		0, 1, 2, 5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000, 10000, 25000, 50000,
	}
	_brokenProjectFractionBuckets = tally.ValueBuckets{
		0, 0.0001, 0.0002, 0.0005, 0.001, 0.0025, 0.005,
		0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 0.75, 0.9, 1,
	}
)

// ErrHookPublish means the log and its projections are durable, but the hook was not confirmed enqueued.
var ErrHookPublish = errors.New("request log hook publication failed")

type hookPublishError struct{ cause error }

func (e hookPublishError) Error() string        { return ErrHookPublish.Error() + ": " + e.cause.Error() }
func (e hookPublishError) Is(target error) bool { return target == ErrHookPublish }
func (e hookPublishError) Unwrap() error        { return e.cause }

// Materializer retains request-log occurrences and advances their derived read models.
type Materializer interface {
	// PersistLog retains one occurrence idempotently and updates projections derived from it.
	PersistLog(context.Context, storage.Storage, entity.RequestLog) error
}

type materializer struct {
	scope           tally.Scope
	now             func() time.Time
	hookRegistry    consumer.TopicRegistry
	hookEventForLog func(entity.RequestLog) *basehook.HookEvent
}

var _ Materializer = (*materializer)(nil)

// MaterializerOption configures request-log materialization.
type MaterializerOption func(*materializer)

// WithHookPublishing announces the retained occurrences selected by eventForLog.
// A registry without a hook topic, or a nil event from the selector, publishes nothing.
func WithHookPublishing(registry consumer.TopicRegistry, eventForLog func(entity.RequestLog) *basehook.HookEvent) MaterializerOption {
	return func(m *materializer) {
		if _, registered := registry.Queue(basehook.TopicKeyHook); registered {
			m.hookRegistry = registry
			m.hookEventForLog = eventForLog
		}
	}
}

// NewMaterializer creates a request-log materializer.
func NewMaterializer(scope tally.Scope, opts ...MaterializerOption) Materializer {
	m := &materializer{
		scope: scope.SubScope("request_log_materializer"),
		now:   time.Now,
	}
	for _, opt := range opts {
		opt(m)
	}
	return m
}

// NewRequestStateLog constructs the occurrence representing the request's current durable state.
// It records the request's persisted outcome reason. fallbackReason applies only when none is
// persisted: on a nonterminal request, or on one made terminal before reasons were persisted.
func NewRequestStateLog(request entity.Request, fallbackReason entity.RequestOutcomeReason) entity.RequestLog {
	outcomeReason := request.OutcomeReason
	if outcomeReason == entity.RequestOutcomeReasonUnknown {
		outcomeReason = fallbackReason
	}
	metadata := make(map[string]string)
	if request.ProjectAnalysisEnabled != nil {
		metadata[MetadataKeyProjectAnalysisEnabled] = strconv.FormatBool(*request.ProjectAnalysisEnabled)
	}
	switch request.BuildStrategy {
	case entity.BuildStrategyFull:
		metadata[MetadataKeyBaseURI] = ""
	case entity.BuildStrategyIncrementalSinceGreen:
		metadata[MetadataKeyBaseURI] = request.BaseURI
	}
	return entity.RequestLog{
		ID:             publish.IntentID(_occurrenceKindState, strconv.FormatInt(int64(request.Version), 10)),
		Queue:          request.Queue,
		RequestID:      request.ID,
		State:          request.State,
		RequestVersion: request.Version,
		OutcomeReason:  outcomeReason,
		Metadata:       metadata,
	}
}

// NewRequestEventLog constructs a stable occurrence for a durable request lifecycle event.
func NewRequestEventLog(
	request entity.Request,
	event entity.RequestEvent,
	occurrence string,
	metadata map[string]string,
) entity.RequestLog {
	return entity.RequestLog{
		ID:        publish.IntentID(_occurrenceKindEvent, string(event), occurrence),
		Queue:     request.Queue,
		RequestID: request.ID,
		Event:     event,
		Metadata:  metadata,
	}
}

func (m *materializer) PersistLog(ctx context.Context, stores storage.Storage, log entity.RequestLog) error {
	if log.TimestampMs == 0 {
		log.TimestampMs = m.now().UnixMilli()
	}

	if err := log.Validate(); err != nil {
		m.count(ctx, "validation_failure")
		return fmt.Errorf("invalid request log occurrence: %w", err)
	}
	retained, err := m.retainRequestLog(ctx, stores.GetRequestLogStore(), log)
	if err != nil {
		return err
	}

	if retained.State != entity.RequestStateUnknown || retained.Event == entity.RequestEventProjectFactsRecorded ||
		retained.Event == entity.RequestEventProjectAnalysisCompleted || retained.Event == entity.RequestEventProjectAnalysisAbandoned {
		if err := materializeRequestProjections(ctx, stores, retained); err != nil {
			m.count(ctx, "projection_failure")
			return err
		}
	}
	return m.publishRetainedHook(ctx, retained)
}

func (m *materializer) publishRetainedHook(ctx context.Context, retained entity.RequestLog) error {
	if m.hookEventForLog == nil {
		return nil
	}
	event := m.hookEventForLog(retained)
	if event == nil {
		return nil
	}
	// A replay can find the log after its first publication failed.
	tags := metrics.TagsFromContext(ctx, metrics.NewTag("event_type", event.GetType()))
	if err := hook.Publish(ctx, m.hookRegistry, retained.Queue, event, retained.RequestID); err != nil {
		metrics.NamedCounter(m.scope, "persist", "hook_errors", 1, tags...)
		return hookPublishError{cause: err}
	}
	metrics.NamedCounter(m.scope, "persist", "hook_events_published", 1, tags...)
	return nil
}

func materializeRequestProjections(ctx context.Context, stores storage.Storage, log entity.RequestLog) error {
	summary, err := materializeRequestSummary(ctx, stores, log)
	if err != nil {
		return err
	}
	return ensureRequestAcceptanceMapping(ctx, stores, summary)
}

func (m *materializer) retainRequestLog(
	ctx context.Context,
	requestLogs storage.RequestLogStore,
	log entity.RequestLog,
) (entity.RequestLog, error) {
	// SubmitQueue deduplicates the message that hands a log to its materializer. Stovepipe has no
	// log topic, so the retained occurrence ID is the retry boundary instead.
	err := requestLogs.Create(ctx, log)
	if err == nil {
		m.count(ctx, "created")
		m.recordProjectResults(ctx, log)
		m.recordFixAvailabilityLatency(ctx, requestLogs, log)
		return log, nil
	}
	if !errors.Is(err, storage.ErrAlreadyExists) {
		m.count(ctx, "storage_failure")
		return entity.RequestLog{}, fmt.Errorf("failed to create request log request_id=%q log_id=%q: %w", log.RequestID, log.ID, err)
	}

	stored, err := requestLogs.Get(ctx, log.RequestID, log.ID)
	if err != nil {
		m.count(ctx, "storage_failure")
		return entity.RequestLog{}, fmt.Errorf("failed to reconcile request log request_id=%q log_id=%q: %w", log.RequestID, log.ID, err)
	}
	if !sameSemanticOccurrence(stored, log) {
		m.count(ctx, "conflict")
		return entity.RequestLog{}, fmt.Errorf("request log conflicts with retained occurrence request_id=%q log_id=%q", log.RequestID, log.ID)
	}
	m.count(ctx, "identical_existing")
	return stored, nil
}

func (m *materializer) count(ctx context.Context, counter string) {
	metrics.NamedCounter(m.scope, "persist", counter, 1, metrics.TagsFromContext(ctx)...)
}

// recordFixAvailabilityLatency samples newly retained first availability occurrences per request and fix.
// Telemetry is best effort: a failed history read must not block hook publication, and concurrent
// first URLs may both skip sampling if each already sees the other. History remains authoritative.
func (m *materializer) recordFixAvailabilityLatency(ctx context.Context, logs storage.RequestLogStore, available entity.RequestLog) {
	if available.Event != entity.RequestEventFixAvailable {
		return
	}
	executorID, fixID := available.Metadata[MetadataKeyExecutorID], available.Metadata[MetadataKeyFixID]
	if executorID == "" || fixID == "" {
		return
	}
	history, err := logs.List(ctx, available.RequestID)
	if err != nil {
		metrics.NamedCounter(m.scope, "fix", "history_read_errors", 1, metrics.NewTag("queue", available.Queue))
		return
	}
	var submittedAt int64
	var sawAvailability bool
	for _, entry := range history {
		if entry.Metadata[MetadataKeyExecutorID] != executorID || entry.Metadata[MetadataKeyFixID] != fixID {
			continue
		}
		switch entry.Event {
		case entity.RequestEventFixAvailable:
			if entry.ID != available.ID {
				return
			}
			sawAvailability = true
		case entity.RequestEventFixSubmitted:
			if entry.TimestampMs > 0 && (submittedAt == 0 || entry.TimestampMs < submittedAt) {
				submittedAt = entry.TimestampMs
			}
		}
	}
	if !sawAvailability || submittedAt == 0 || submittedAt > available.TimestampMs {
		return
	}
	metrics.NamedHistogram(m.scope, "fix", "submit_to_available", metrics.LongLatencyBuckets,
		metrics.NewTag("queue", available.Queue), metrics.NewTag("executor", executorID),
		metrics.NewTag("reused", strconv.FormatBool(available.Metadata[MetadataKeyChangeReused] == "true")),
	).RecordDuration(time.Duration(available.TimestampMs-submittedAt) * time.Millisecond)
}

func (m *materializer) recordProjectResults(ctx context.Context, log entity.RequestLog) {
	if log.Event != entity.RequestEventProjectFactsRecorded {
		return
	}

	count, broken, err := projectCounts(log)
	if err != nil {
		return
	}

	tags := metrics.TagsFromContext(ctx)
	metrics.NamedCounter(m.scope, "project_analysis", "project_results", int64(count-broken),
		append(tags, metrics.NewTag("status", "green"))...)
	metrics.NamedCounter(m.scope, "project_analysis", "project_results", int64(broken),
		append(tags, metrics.NewTag("status", "broken"))...)

	metrics.NamedHistogram(m.scope, "project_analysis", "project_results_per_request",
		_projectResultCountBuckets, tags...).RecordValue(float64(count))
	metrics.NamedHistogram(m.scope, "project_analysis", "broken_projects_per_request",
		_projectResultCountBuckets, tags...).RecordValue(float64(broken))

	if broken > 0 {
		metrics.NamedCounter(m.scope, "project_analysis", "requests_with_broken_projects", 1, tags...)
	}
	if count > 0 {
		metrics.NamedHistogram(m.scope, "project_analysis", "broken_project_fraction_per_request",
			_brokenProjectFractionBuckets, tags...).RecordValue(float64(broken) / float64(count))
	}
}

func sameSemanticOccurrence(stored, candidate entity.RequestLog) bool {
	// This list is the compatibility boundary for duplicate reconciliation. New entity fields do not
	// become conflict-sensitive until they are deliberately added here.
	return stored.ID == candidate.ID &&
		stored.Queue == candidate.Queue &&
		stored.RequestID == candidate.RequestID &&
		stored.State == candidate.State &&
		stored.Event == candidate.Event &&
		stored.RequestVersion == candidate.RequestVersion &&
		stored.OutcomeReason == candidate.OutcomeReason &&
		metadataCompatible(stored.Metadata, candidate.Metadata)
}

func metadataCompatible(stored, candidate map[string]string) bool {
	// Keys present on only one side permit additive rollout against older immutable rows. Values
	// emitted by both versions must still agree.
	for key, storedValue := range stored {
		if candidateValue, ok := candidate[key]; ok && candidateValue != storedValue {
			return false
		}
	}
	return true
}
