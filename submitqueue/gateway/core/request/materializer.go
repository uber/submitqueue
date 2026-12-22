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

package request

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"time"

	"github.com/uber-go/tally"
	basehook "github.com/uber/submitqueue/api/base/hook"
	"github.com/uber/submitqueue/platform/base/change"
	"github.com/uber/submitqueue/platform/base/change/identity"
	"github.com/uber/submitqueue/platform/consumer"
	platformhook "github.com/uber/submitqueue/platform/hook"
	"github.com/uber/submitqueue/platform/metrics"
	"github.com/uber/submitqueue/submitqueue/core/hookevent"
	"github.com/uber/submitqueue/submitqueue/entity"
	basestorage "github.com/uber/submitqueue/submitqueue/extension/storage"
	gwstorage "github.com/uber/submitqueue/submitqueue/gateway/extension/storage"
)

// Materializer appends request logs and projects the winning public request state.
// It owns winner selection, optimistic concurrency, and public projection repair.
// Every store it touches is queue-scoped, so each call resolves the aggregate once
// from the queue carried on the log being persisted.
type Materializer struct {
	identityParser change.URIParser
	stores         gwstorage.Factory
	metricsScope   tally.Scope
	hookRegistry   consumer.TopicRegistry
	publishesHooks bool
}

// MaterializerOption configures a Materializer.
type MaterializerOption func(*Materializer)

// WithMetricsScope emits request lifecycle metrics on scope. Without it the
// materializer emits none.
func WithMetricsScope(scope tally.Scope) MaterializerOption {
	return func(m *Materializer) { m.metricsScope = scope }
}

// WithHookPublishing publishes request hook events (see submitqueue/core/hookevent)
// to registry's hook topic. Registering that topic is how a host opts in, so a
// registry without it, like a materializer without this option, publishes none.
func WithHookPublishing(registry consumer.TopicRegistry) MaterializerOption {
	return func(m *Materializer) {
		_, registered := registry.Queue(basehook.TopicKeyHook)
		m.hookRegistry = registry
		m.publishesHooks = registered
	}
}

// WithChangeURIParser selects the integration-owned local grammar for admission and projection.
// Use the same registry for exact reads, migration and every gateway writer.
func WithChangeURIParser(parser change.URIParser) MaterializerOption {
	return func(m *Materializer) { m.identityParser = parser }
}

// ParseChange validates the untrusted URI envelope without metadata calls or mutations.
func (m *Materializer) ParseChange(c change.Change) ([]change.Identity, error) {
	parsed, err := change.ParseIdentities(c, m.identityParser)
	if err != nil {
		return nil, err
	}
	for _, identity := range parsed {
		if err := entity.ValidateRequestURILengths(identity.ReviewURI(), identity.ChangeURI()); err != nil {
			return nil, err
		}
	}
	return parsed, nil
}

// NewMaterializer creates a request read-model materializer.
func NewMaterializer(stores gwstorage.Factory, opts ...MaterializerOption) *Materializer {
	m := &Materializer{stores: stores, metricsScope: tally.NoopScope, identityParser: identity.Builtins()}
	for _, opt := range opts {
		opt(m)
	}
	return m
}

// PersistLog appends one audit log and materializes its winning state.
// Projection errors are returned so queue deliveries are retried rather than silently dropping the side write.
// Because the append happens first, retrying after a projection failure may retain another copy of the event in History.
func (m *Materializer) PersistLog(ctx context.Context, log entity.RequestLog) error {
	stores, err := m.stores.For(gwstorage.Config{QueueName: log.Queue})
	if err != nil {
		return fmt.Errorf("failed to resolve storage for queue %q: %w", log.Queue, err)
	}
	logs := stores.GetRequestLogStore()
	summaries := stores.GetRequestSummaryStore()

	if err := logs.Insert(ctx, log); err != nil {
		return fmt.Errorf("failed to insert request log request_id=%s: %w", log.RequestID, err)
	}

	for {
		summary, err := summaries.Get(ctx, log.RequestID)
		if err != nil {
			return fmt.Errorf("failed to get request summary request_id=%s: %w", log.RequestID, err)
		}

		identities, err := m.ParseChange(change.Change{URIs: summary.ChangeURIs})
		if err != nil {
			return fmt.Errorf("invalid stored Change contract request_id=%s: %w", summary.RequestID, err)
		}

		beforeUpdate, updatedSummary := summary, false
		if updated, ok := projectLog(log, summary); ok {
			// Stored with the finish, so every change's event and every
			// redelivery announce the same stage. Only hook events carry it.
			if m.publishesHooks {
				updated = m.withStageFromHistory(ctx, logs, updated)
			}
			oldVersion := summary.Version
			newVersion := oldVersion + 1
			if err := summaries.Update(ctx, updated, oldVersion, newVersion); err != nil {
				if errors.Is(err, basestorage.ErrVersionMismatch) {
					continue
				}
				return fmt.Errorf("failed to update request summary request_id=%s: %w", log.RequestID, err)
			}
			updated.Version = newVersion
			m.recordLifecycleTransition(summary, updated)
			summary, updatedSummary = updated, true
		}

		if summary.Status == entity.RequestStatusAccepting {
			return nil
		}
		// Before the mapping writes: a redelivery after a failed write does not
		// repeat this update, so the receipt would never be announced.
		if updatedSummary && beforeUpdate.Status == entity.RequestStatusAccepting {
			m.announceReceipt(ctx, summary)
		}
		if err := ensureRequestURIMappings(ctx, stores.GetRequestURIStore(), summary, identities); err != nil {
			return err
		}
		if err := ensureRequestReceiptMapping(ctx, stores.GetRequestReceiptStore(), summary); err != nil {
			return err
		}
		if err := m.announceStatusChange(ctx, log, summary); err != nil {
			return err
		}
		return m.announceFinish(ctx, log, summary)
	}
}

// recordLifecycleTransition counts a request's public lifecycle milestones from
// one successful summary update.
//
// Each milestone is recorded on the update that crosses it, never on a winning
// log that merely restates it: an orchestrator retry re-publishes a terminal log
// with the same request version and a newer timestamp, which wins logWins and
// rewrites the summary again. Comparing the summary before and after the update
// is what keeps each request counted once.
func (m *Materializer) recordLifecycleTransition(before, after entity.RequestSummary) {
	queueTag := metrics.NewTag("queue", after.Queue)
	if before.Status == entity.RequestStatusAccepting && after.Status != entity.RequestStatusAccepting {
		metrics.NamedCounter(m.metricsScope, "request_lifecycle", "accepted", 1, queueTag)
		m.recordChangeCount("accepted_changes", len(after.ChangeURIs), queueTag)
	}
	if isTerminalStatus(before.Status) || !isTerminalStatus(after.Status) {
		return
	}
	statusTag := metrics.NewTag("status", string(after.Status))
	terminatedTags := []metrics.Tag{queueTag, statusTag, metrics.NewTag("from_status", string(before.Status))}
	category := entity.FailureCategory(after.Metadata[entity.RequestLogMetadataKeyFailureCategory])
	if after.Status == entity.RequestStatusError && category != entity.FailureCategoryUnknown {
		terminatedTags = append(terminatedTags, metrics.NewTag("failure_category", string(category)))
	}
	metrics.NamedCounter(m.metricsScope, "request_lifecycle", "terminated", 1, terminatedTags...)
	m.recordChangeCount("terminated_changes", len(after.ChangeURIs), terminatedTags...)
	if before.ReceivedAtMs <= 0 {
		return
	}
	// Clock skew between the gateway and the orchestrator can put the terminal timestamp before receipt.
	elapsed := max(time.Duration(after.StatusTimestampMs-before.ReceivedAtMs)*time.Millisecond, 0)
	metrics.NamedHistogram(m.metricsScope, "request_lifecycle", "end_to_end_latency", metrics.LandLatencyBuckets,
		queueTag, statusTag).RecordDuration(elapsed)
}

func (m *Materializer) recordChangeCount(name string, changes int, tags ...metrics.Tag) {
	if changes > 0 {
		metrics.NamedCounter(m.metricsScope, "request_lifecycle", name, int64(changes), tags...)
	}
}

// announceReceipt announces the receipt on the update that took the summary
// out of accepting.
//
// The receipt is announced once. Nothing redelivers the accepting step, so a
// failed receipt publish is only counted: returning it would retry nothing, and
// on Land it would read as a failed accepted log.
func (m *Materializer) announceReceipt(ctx context.Context, summary entity.RequestSummary) {
	if !m.publishesHooks {
		return
	}
	for _, event := range hookevent.NewRequestReceived(summary) {
		_ = m.publishRequestHookEvent(ctx, summary, event)
	}
}

// announceStatusChange announces the summary's pipeline status whenever log
// restates it, so a failed publish is returned and the log's redelivery repairs
// it. A log a newer status has superseded restates nothing and is not announced.
func (m *Materializer) announceStatusChange(ctx context.Context, log entity.RequestLog, summary entity.RequestSummary) error {
	if !m.publishesHooks || !logRestatesSummary(log, summary) {
		return nil
	}
	for _, event := range hookevent.NewRequestStatusChanged(summary) {
		if err := m.publishRequestHookEvent(ctx, summary, event); err != nil {
			return err
		}
	}
	return nil
}

// announceFinish announces the finish whenever log restates a finished summary.
// It is announced on every delivery of its log, so a failed publish is returned
// and the log's redelivery repairs it.
func (m *Materializer) announceFinish(ctx context.Context, log entity.RequestLog, summary entity.RequestSummary) error {
	if !m.publishesHooks || !logRestatesSummary(log, summary) {
		return nil
	}
	for _, event := range hookevent.NewRequestFinished(summary) {
		if err := m.publishRequestHookEvent(ctx, summary, event); err != nil {
			return err
		}
	}
	return nil
}

// isStageStatus reports whether status is one a request can finish in: started,
// or a pipeline status.
func isStageStatus(status entity.RequestStatus) bool {
	return status == entity.RequestStatusStarted || hookevent.IsPipelineStatus(status)
}

// withStageFromHistory returns summary with the stage of a failed or cancelled
// request that has none yet: the last pipeline status in the request's history,
// skipping cancelling. A pipeline log that reaches the gateway after the terminal
// log can make it an earlier status, or leave it out. A history that cannot be
// read leaves the stage out and is counted, so a field only hooks use never
// holds up the finish.
func (m *Materializer) withStageFromHistory(ctx context.Context, logs basestorage.RequestLogStore, summary entity.RequestSummary) entity.RequestSummary {
	finishedWithStage := summary.Status == entity.RequestStatusError || summary.Status == entity.RequestStatusCancelled
	if !finishedWithStage || summary.Metadata[entity.RequestLogMetadataKeyStage] != "" {
		return summary
	}
	history, err := logs.List(ctx, summary.RequestID)
	if err != nil && !errors.Is(err, basestorage.ErrNotFound) {
		metrics.NamedCounter(m.metricsScope, "request_hook", "stage_lookup_errors", 1, metrics.NewTag("queue", summary.Queue))
		return summary
	}
	// List orders by timestamp, so the last match is the latest.
	stage := entity.RequestStatusUnknown
	for _, entry := range history {
		if entry.Type == entity.RequestLogTypeStatus && isStageStatus(entry.Status) {
			stage = entry.Status
		}
	}
	if stage != entity.RequestStatusUnknown {
		summary.Metadata = entity.StageMetadata(summary.Metadata, stage)
	}
	return summary
}

func (m *Materializer) publishRequestHookEvent(ctx context.Context, summary entity.RequestSummary, event *basehook.HookEvent) error {
	if err := platformhook.Publish(ctx, m.hookRegistry, summary.Queue, event, summary.RequestID); err != nil {
		metrics.NamedCounter(m.metricsScope, "request_hook", "publish_errors", 1,
			metrics.NewTag("queue", summary.Queue), metrics.NewTag("event_type", event.GetType()))
		return fmt.Errorf("failed to publish %s hook event request_id=%s: %w", event.GetType(), summary.RequestID, err)
	}
	return nil
}

// logRestatesSummary reports whether log carries the status and request version
// summary shows, whether log just set them or repeats them.
func logRestatesSummary(log entity.RequestLog, summary entity.RequestSummary) bool {
	return log.Type == entity.RequestLogTypeStatus && log.Status == summary.Status && log.RequestVersion == summary.RequestVersion
}

// projectLog returns the summary log projects onto, and false when it changes
// nothing. A winning log replaces the status and its details. A log restating a
// finished status and version only fills details the summary lacks, whatever its
// timestamp: a resend carries none of the original's and can reach the gateway
// before it, and the announced finish must keep describing the same failure.
func projectLog(log entity.RequestLog, summary entity.RequestSummary) (entity.RequestSummary, bool) {
	restatesFinish := isTerminalStatus(log.Status) && logRestatesSummary(log, summary)
	updated := summary
	switch {
	case logWins(log, summary):
		updated.Status = log.Status
		updated.RequestVersion = log.RequestVersion
		updated.StatusTimestampMs = log.TimestampMs
		updated.LastError, updated.Metadata = log.LastError, summaryMetadata(log.Metadata)
		if restatesFinish {
			updated.LastError, updated.Metadata = fillFinishedDetails(log, summary)
		}
		return updated, true
	case restatesFinish:
		updated.LastError, updated.Metadata = fillFinishedDetails(log, summary)
		return updated, updated.LastError != summary.LastError || !maps.Equal(updated.Metadata, summary.Metadata)
	default:
		return summary, false
	}
}

// fillFinishedDetails keeps the summary's reason and metadata and adds what log has that they lack.
func fillFinishedDetails(log entity.RequestLog, summary entity.RequestSummary) (string, map[string]string) {
	lastError := summary.LastError
	if lastError == "" {
		lastError = log.LastError
	}
	metadata := summaryMetadata(summary.Metadata)
	for key, value := range summaryMetadata(log.Metadata) {
		if _, ok := metadata[key]; !ok {
			metadata[key] = value
		}
	}
	return lastError, metadata
}

// summaryMetadata copies a log's metadata for a summary, without the resent
// marker: it describes one log, not the request.
func summaryMetadata(metadata map[string]string) map[string]string {
	summary := cloneMetadata(metadata)
	delete(summary, entity.RequestLogMetadataKeyResent)
	return summary
}

func isTerminalStatus(status entity.RequestStatus) bool {
	return entity.IsRequestStateTerminal(entity.RequestState(status))
}

// ensureRequestURIMappings retries every immutable mapping, including after partial activation.
func ensureRequestURIMappings(ctx context.Context, uris basestorage.RequestURIStore, summary entity.RequestSummary, identities []change.Identity) error {
	for _, identity := range identities {
		mapping := entity.RequestURI{
			ReviewURI:    identity.ReviewURI(),
			ChangeURI:    identity.ChangeURI(),
			Queue:        summary.Queue,
			ReceivedAtMs: summary.ReceivedAtMs,
			RequestID:    summary.RequestID,
		}
		if err := uris.Create(ctx, mapping); err != nil && !errors.Is(err, basestorage.ErrAlreadyExists) {
			return fmt.Errorf("failed to create request URI mapping request_id=%s change_uri=%s: %w", summary.RequestID, mapping.ChangeURI, err)
		}
	}
	return nil
}

// logWins keeps accepting internal, treats accepted as the lowest public state,
// then applies versioned-terminal precedence and timestamp ordering.
//
// Only status entries are candidates. An event describes work happening
// underneath the request's position — a build starting or finishing on one of
// several concurrent speculation paths — so it has no status to project, and its
// Status field is unset.
func logWins(log entity.RequestLog, summary entity.RequestSummary) bool {
	if log.Type != entity.RequestLogTypeStatus {
		return false
	}
	if summary.Status == entity.RequestStatusAccepting {
		return log.Status != entity.RequestStatusAccepting
	}
	if log.Status == entity.RequestStatusAccepting {
		return false
	}
	if log.Status == entity.RequestStatusAccepted && summary.Status != entity.RequestStatusAccepted {
		return false
	}

	incomingTerminal := isVersionedTerminal(log)
	currentTerminal := isVersionedTerminalSummary(summary)
	if incomingTerminal != currentTerminal {
		return incomingTerminal
	}
	if incomingTerminal {
		if log.RequestVersion != summary.RequestVersion {
			return log.RequestVersion > summary.RequestVersion
		}
	}
	return log.TimestampMs > summary.StatusTimestampMs
}

func isVersionedTerminalSummary(summary entity.RequestSummary) bool {
	return summary.RequestVersion > 0 && entity.IsRequestStateTerminal(entity.RequestState(summary.Status))
}

func isVersionedTerminal(log entity.RequestLog) bool {
	return log.RequestVersion > 0 && entity.IsRequestStateTerminal(entity.RequestState(log.Status))
}

func cloneMetadata(metadata map[string]string) map[string]string {
	if metadata == nil {
		return map[string]string{}
	}
	return maps.Clone(metadata)
}
