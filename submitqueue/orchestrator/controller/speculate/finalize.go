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

package speculate

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/uber/submitqueue/platform/metrics"
	"github.com/uber/submitqueue/platform/publish"
	"github.com/uber/submitqueue/submitqueue/core/topickey"
	"github.com/uber/submitqueue/submitqueue/entity"
	storage "github.com/uber/submitqueue/submitqueue/extension/storage"
	corebatch "github.com/uber/submitqueue/submitqueue/orchestrator/core/batch"
	corerequest "github.com/uber/submitqueue/submitqueue/orchestrator/core/request"
	orchstorage "github.com/uber/submitqueue/submitqueue/orchestrator/extension/storage"
)

// finalize reaches and enacts every outcome this run can conclude, and leaves
// snap.speculating holding the heads still open to new work.
//
// Everything here is a fact, not a choice: a path a resolved dependency ruled
// out is dead, a head whose passed builds establish a land verdict lands,
// and a batch the user cancelled is finished once its last build stops.
// Finalizing before the Speculator is asked is what keeps its work from
// being wasted — asked first, it would propose builds for a head that is
// already landing.
//
// Outcomes cascade, and the head loop runs to a fixed point to collapse a
// whole cascade into this one run:
//
//	A fails ──breaks──► B's last live path [A succeeds] ──► B fails
//	       ──breaks──► C's [A succeeds, ...] paths       ──► maybe C too
//
// One pass would only catch dependents that happen to come after their
// prerequisite in queue order — and that order is not even specified —
// leaving the rest to wait for an unrelated later signal. The loop terminates
// because every iteration but the last finalizes at least one head.
//
// Each generation is committed before the next is derived from it, because an
// outcome must be durable before anything is allowed to depend on it.
// Deciding the whole cascade up front and writing afterwards would enact
// dependents of an outcome whose own write then lost its compare-and-swap —
// and the loser of that race is not always benign: a cancellation loses
// precisely to a land that got there first, which leaves the batch
// *succeeded*, after its dependents were already failed on the assumption it
// was cancelled. Committing per generation costs no extra reads — the
// snapshot is read once, and the writes are ones this run makes anyway.
func (c *Controller) finalize(ctx context.Context, snap *snapshot) error {
	nowMs := time.Now().UnixMilli()

	// Cancellations first: a cancelled batch is a resolved dependency like any
	// other, and the heads below have to see it as one.
	if err := c.finalizeCancellations(ctx, snap, nowMs); err != nil {
		return err
	}

	open := snap.speculating
	for {
		decided := 0
		var stillOpen []entity.Batch

		for _, batch := range open {
			// Fold in what the facts already imply about this head's paths:
			// a finished dependency breaks every path that bet against it.
			set, exists := snap.pathSets[batch.ID]
			before, hadPassed := passedEntry(set)
			if exists && cancelBrokenPathsInSet(&set, *snap, nowMs) {
				snap.pathSets[batch.ID] = set
				snap.markDirty(batch.ID)
			}

			decision := decide(batch, set, *snap)

			if err := c.reportSpeculation(ctx, batch, set, *snap, before, hadPassed, decision); err != nil {
				return err
			}

			if decision == outcomeWait {
				stillOpen = append(stillOpen, batch)
				continue
			}

			bypassed := false
			if decision == outcomeLand {
				// The winning path carries the head out of the queue; its
				// siblings cannot help it any more and are still holding CI
				// slots the rest of the queue could use.
				winner, ok := landablePath(set, *snap)
				if !ok {
					winner, bypassed = bypassablePath(batch, set, *snap)
				}
				if supersede(&set, winner.ID, nowMs, snap.undispatched) {
					snap.pathSets[batch.ID] = set
					snap.markDirty(batch.ID)
				}
			}

			committed, err := c.commitOutcome(ctx, snap, batch, decision)
			if err != nil {
				return err
			}
			if !committed {
				// Another writer owns this batch now, so our view of it is
				// stale. Dropped rather than kept open: nothing may be derived
				// from an outcome that did not land, and the Speculator must
				// not be offered a head whose set we could not write.
				continue
			}
			if bypassed {
				metrics.NamedCounter(c.metricsScope, opName, "bypass", 1, metrics.TagsFromContext(ctx)...)
			}
			c.recordOutcome(snap, batch.ID, decision)
			decided++
		}

		open = stillOpen
		if decided == 0 {
			break
		}
	}
	snap.speculating = open

	return nil
}

// reportSpeculation records what the fold above did to a head's passed path.
// Both facts are per-path and the head stays BatchStateSpeculating throughout,
// so neither is a status and the request log is the only place they show up.
//
// before comes from passedEntry, not livePassedPath: that predicate and the
// fold both exclude a contradicted path, so two livePassedPath calls could
// never see the loss. Only the run that does the breaking sees it at all.
//
// Nothing is stored, so this runs on every pass and leans on the occurrence to
// collapse repeats — a path ID hashes its head with its assumptions, so one
// passed path re-observed stays one entry while a re-plan's winner is a new one.
func (c *Controller) reportSpeculation(
	ctx context.Context,
	batch entity.Batch,
	set entity.SpeculationPathSet,
	snap snapshot,
	before entity.SpeculationPathEntry,
	hadPassed bool,
	decision outcome,
) error {
	after, hasPassed := livePassedPath(set, snap)

	// A land is decided on the same live passed path, so an ungated report
	// would claim a wait on every head that lands straight through.
	event, path := entity.RequestEventWaiting, after
	switch {
	case hasPassed && decision == outcomeWait:
	case hadPassed && !hasPassed:
		event, path = entity.RequestEventInvalidated, before
	default:
		return nil
	}

	if err := corerequest.PublishBatchEvents(ctx, c.registry, batch.Queue, batch.Contains,
		event, path.ID, map[string]string{
			"batch_id": batch.ID,
			"path_id":  path.ID,
		},
	); err != nil {
		metrics.NamedCounter(c.metricsScope, opName, "request_log_errors", 1, metrics.TagsFromContext(ctx)...)
		// Attributed to this head, not the trigger: the loop walks the whole
		// queue, so the batch whose members could not be told is usually not the
		// one the message named.
		return c.attributed(ctx, fmt.Errorf("failed to publish request events for batch %s: %w", batch.ID, err),
			entity.BatchSubject(batch.ID))
	}
	return nil
}

// finalizeCancellations marks every path of a cancelling batch stopped and,
// once they all have, drives the batch to cancelled.
//
// This is the whole of the cancel hand-off: the cancel controller writes the
// user's intent and publishes the batch here, and from then on a cancelling
// batch is just another batch the run walks. A batch is not cancelled the
// moment it is asked to be — its builds hold their CI slots until they
// actually stop — so the run marks the paths, the poll loop asks the runner
// to stop them, and whichever later run sees them stopped finishes the
// job. That is why cancellation is best effort, and why a land that wins the
// race still prevails.
func (c *Controller) finalizeCancellations(ctx context.Context, snap *snapshot, nowMs int64) error {
	// TODO(respeculate-collateral): re-enqueue Land for every request in batch.Contains
	// except the user-cancelled request. Today the whole batch dies (per spec) and the
	// collateral requests need a fresh request ID and a re-publish to TopicKeyStart so
	// they can be re-batched without the cancelled change.
	for _, batch := range snap.inFlight {
		if batch.State != entity.BatchStateCancelling {
			continue
		}
		metrics.NamedCounter(c.metricsScope, opName, "cancel_batch", 1, metrics.TagsFromContext(ctx)...)

		set, exists := snap.pathSets[batch.ID]
		if exists && cancelAllPaths(&set, nowMs, snap.undispatched) {
			snap.pathSets[batch.ID] = set
			snap.markDirty(batch.ID)
		}

		// An absent set means nothing was ever funded, so there is nothing to
		// wait for. Statuses here already reflect what the build stages saw —
		// read folded that in — so a path still reading as unstopped really is.
		if exists && !allPathsStopped(set) {
			metrics.NamedCounter(c.metricsScope, opName, "cancel_awaiting_paths", 1, metrics.TagsFromContext(ctx)...)
			c.logger.Debugw("cancelling batch; waiting for its builds to stop",
				"batch_id", batch.ID,
				"queue", batch.Queue,
			)
			continue
		}

		committed, err := c.commitOutcome(ctx, snap, batch, outcomeCancel)
		if err != nil {
			return err
		}
		if committed {
			c.recordOutcome(snap, batch.ID, outcomeCancel)
		}
	}
	return nil
}

// commitOutcome persists a decided batch's path changes and enacts its
// outcome, reporting whether the outcome actually landed. False means another
// writer moved the head on, and nothing else in this run may be derived from
// this outcome.
//
// The two writes belong together because the outcome is only meaningful with
// the paths it was read from. A lost path-set compare-and-swap means the
// outcome decided from our copy may no longer be right, so the state write is
// not attempted.
func (c *Controller) commitOutcome(ctx context.Context, snap *snapshot, batch entity.Batch, decision outcome) (bool, error) {
	if snap.isDirty(batch.ID) {
		set, exists := snap.pathSets[batch.ID]
		stored, err := c.persist(ctx, snap.store, set, exists)
		if err != nil {
			if errors.Is(err, storage.ErrVersionMismatch) {
				metrics.NamedCounter(c.metricsScope, opName, "path_set_cas_lost", 1, metrics.TagsFromContext(ctx)...)
				c.logger.Infow("lost a path set write; the next run re-plans this head",
					"batch_id", batch.ID,
					"queue", batch.Queue,
				)
				// Abandon the stale copy so write does not retry it.
				snap.markClean(batch.ID)
				return false, nil
			}
			return false, c.attributed(ctx, err, entity.BatchSubject(batch.ID))
		}
		snap.pathSets[batch.ID] = stored
		snap.markClean(batch.ID)
	}

	// Attributed here rather than at each leaf: this is the one place that
	// knows which batch the whole commit is for, and the finalize loop runs it
	// over every decided batch in the queue — rarely the one on the message.
	var concludeMeta map[string]string
	if decision == outcomeFail {
		concludeMeta = speculationFailureMetadata(snap.pathSets[batch.ID], *snap)
	}
	landed, err := c.applyOutcome(ctx, snap.store, batch, decision, snap.isTrigger(batch.ID), concludeMeta)
	if err != nil {
		return landed, c.attributed(ctx, err, entity.BatchSubject(batch.ID))
	}
	if landed {
		// Named under batch_shape rather than opName so wildcards over the controller's process.* counters never
		// match the histogram's bucket series.
		metrics.NamedHistogram(c.metricsScope, "batch_shape", "paths", metrics.CountBuckets, metrics.TagsFromContext(ctx)...).
			RecordValue(float64(len(snap.pathSets[batch.ID].Paths)))
	}
	return landed, nil
}

// recordOutcome writes an outcome's terminal state back into the snapshot so
// the rest of the run reasons from it, exactly as it would from an outcome
// recorded before the run started. It is called only once that state is
// durable — see commitOutcome — because everything concluded about the
// batches stacked on this one is derived from it.
//
// Only a terminal outcome is recorded. Landing is not terminal — a head
// stacked on this one assumed it would *succeed*, and it has not yet — so a
// land outcome resolves nothing for anybody else.
func (c *Controller) recordOutcome(snap *snapshot, batchID string, decision outcome) {
	state, terminal := decision.terminalState()
	if !terminal {
		return
	}
	batch := snap.batches[batchID]
	batch.State = state
	snap.batches[batchID] = batch
}

// applyOutcome enacts a decided outcome on a batch, reporting whether the
// state write landed.
//
// Nothing is dispatched until the state it describes is durable, so no
// consumer can act on an outcome a lost compare-and-swap refused to write. The
// cost is a dispatch that fails on a batch finalize no longer walks, which the
// recovery message and Process's self-heal exist to repair.
//
// concludeMeta is the failure a failed batch carries to conclude.
func (c *Controller) applyOutcome(ctx context.Context, store orchstorage.Storage, batch entity.Batch, decision outcome, isTriggerBatch bool, concludeMeta map[string]string) (bool, error) {
	var state entity.BatchState

	switch decision {
	case outcomeLand:
		state = entity.BatchStateLanding

	case outcomeFail, outcomeCancel:
		state, _ = decision.terminalState()

	default:
		// outcomeWait: nothing to enact. Listed explicitly so an unknown or
		// zero outcome can never fall into an enacting arm.
		return false, nil
	}

	if !isTriggerBatch {
		if err := c.recoverable(ctx, store, batch); err != nil {
			return false, err
		}
	}

	// Through Transition, so the queue's membership record moves with the
	// state. A raw CAS would leave the batch filed under the bucket it just
	// left, and since records are only ever added, every later run of this
	// queue would go on listing and hydrating it.
	if _, err := corebatch.Transition(ctx, store, batch, state); err != nil {
		if errors.Is(err, storage.ErrVersionMismatch) {
			metrics.NamedCounter(c.metricsScope, opName, "outcome_cas_lost", 1, metrics.TagsFromContext(ctx)...)
			return false, nil
		}
		metrics.NamedCounter(c.metricsScope, opName, "storage_errors", 1, metrics.TagsFromContext(ctx)...)
		return false, err
	}

	metrics.NamedCounter(c.metricsScope, opName, "outcome", 1, metrics.TagsFromContext(ctx, metrics.NewTag("outcome", string(decision)))...)
	c.logger.Debugw("batch outcome",
		"batch_id", batch.ID,
		"queue", batch.Queue,
		"outcome", string(decision),
		"state", string(state),
	)

	switch decision {
	case outcomeLand:
		if err := c.dispatchLand(ctx, batch); err != nil {
			return true, err
		}

	case outcomeFail, outcomeCancel:
		// A failed batch carries its reason to conclude on the message, so the
		// requests' terminal log records why speculation could not land it.
		// Cancellation carries none — the cancel path owns that reason.
		//
		// Named for the run that decided it, so a redelivery re-deriving the
		// same outcome does not conclude the batch twice, and so it stays
		// distinct from the conclude landsignal sends for a landed batch.
		// A conclude that goes missing is recovered by fanout, which is
		// deliberately un-deduplicated.
		if err := c.publishBatchIDWithMetadata(ctx, topickey.TopicKeyConclude, publish.IntentID(batch.ID, "conclude", "speculate"), batch.ID, batch.Queue, batch.Queue, concludeMeta); err != nil {
			metrics.NamedCounter(c.metricsScope, opName, "publish_errors", 1, metrics.TagsFromContext(ctx)...)
			return true, fmt.Errorf("failed to publish batch %s to conclude: %w", batch.ID, err)
		}
	}
	return true, nil
}

// speculationFailureMetadata is the conclude metadata of a head with no viable
// future. A live path whose build failed makes it the change's build failure.
// When every live path was cancelled instead, by the CI provider or anyone but
// SubmitQueue, nothing showed the change broken, so it fails as an internal
// error the author can resubmit. hasNoViableFuture needs a live path, so the
// last case is a guard that claims neither.
func speculationFailureMetadata(set entity.SpeculationPathSet, snap snapshot) map[string]string {
	cancelled := false
	for _, entry := range set.Paths {
		if assumptionBroken(entry.Path, snap) {
			continue
		}
		switch entry.Status {
		case entity.SpeculationPathStatusFailed:
			return failureMetadata("no speculation path could pass; every viable build failed or was cancelled", entity.FailureCategoryBuildFailed)
		case entity.SpeculationPathStatusCancelled:
			cancelled = true
		}
	}
	if cancelled {
		return failureMetadata("no speculation path could pass; every viable build was cancelled", entity.FailureCategoryInternalError)
	}
	return failureMetadata("no speculation path could pass", entity.FailureCategoryInternalError)
}

func failureMetadata(reason string, category entity.FailureCategory) map[string]string {
	return map[string]string{
		topickey.MetadataKeyFailureReason:   reason,
		topickey.MetadataKeyFailureCategory: string(category),
	}
}

// dispatchLand reports speculation finished and hands the batch to the land
// stage. The stable ID means a redelivery or the Landing self-heal dedupes
// against the request already sent instead of landing twice; the status goes
// first so it cannot be timestamped after the landing the dispatch triggers.
func (c *Controller) dispatchLand(ctx context.Context, batch entity.Batch) error {
	if err := corerequest.PublishBatchLogs(ctx, c.registry, batch.Queue, batch.Contains,
		entity.RequestStatusSpeculated, batch.ID, map[string]string{"batch_id": batch.ID},
	); err != nil {
		metrics.NamedCounter(c.metricsScope, opName, "request_log_errors", 1, metrics.TagsFromContext(ctx)...)
		return fmt.Errorf("failed to publish request logs for batch %s: %w", batch.ID, err)
	}

	if err := c.publishBatchID(ctx, topickey.TopicKeyLand, publish.IntentID(batch.ID, "land-dispatch"), batch.ID, batch.Queue, batch.Queue); err != nil {
		metrics.NamedCounter(c.metricsScope, opName, "publish_errors", 1, metrics.TagsFromContext(ctx)...)
		return fmt.Errorf("failed to publish batch %s to land: %w", batch.ID, err)
	}
	return nil
}

// recoverable gives a batch a message of its own before this run moves it out
// of the speculating set, so what has to follow the write cannot be stranded
// by a failure afterwards.
//
// A batch named by a message is repaired through it: a redelivery re-publishes
// from one of Process's self-heal branches, and a persistent failure
// dead-letters by name. A cascade-decided batch has neither, and finalize only
// walks heads still speculating — so a batch in Landing would never reach Runway,
// and a terminal one would leave its requests unreconciled.
//
// Distinct per publish: the guarantee being bought is that a message exists at
// all, and a stable ID would let the queue answer "one already did" with a
// success that writes nothing.
//
// Published before the state write, not after: sent afterwards it is one more
// thing that can fail exactly when everything else is failing, leaving the
// obligation created and the means to discharge it gone. Sent first, a
// failure means nothing was written at all and the retry re-derives the whole
// decision from unchanged state. A duplicate is harmless — Speculate
// tolerates any batch state, and if the write never lands the message is just
// a nudge that re-plans a queue nothing has changed.
func (c *Controller) recoverable(ctx context.Context, store orchstorage.Storage, batch entity.Batch) error {
	if err := c.publishBatchID(ctx, topickey.TopicKeySpeculate, publish.UniqueID(batch.ID), batch.ID, batch.Queue, batch.Queue); err != nil {
		metrics.NamedCounter(c.metricsScope, opName, "publish_errors", 1, metrics.TagsFromContext(ctx)...)
		return fmt.Errorf("failed to publish recovery signal for batch %s: %w", batch.ID, err)
	}
	metrics.NamedCounter(c.metricsScope, opName, "recovery_signal_published", 1, metrics.TagsFromContext(ctx)...)
	return nil
}

// markCancelling asks every live path in the set to stop — except the ones
// keep returns true for — and reports whether anything changed. A live path
// is one neither terminal nor already cancelling.
//
// Cancelling is intent, not fact: the build may still be occupying CI, and
// only an observation of it actually stopping moves the path on to cancelled.
// A path in undispatched has no build to observe, so it is cancelled outright;
// leaving it cancelling would hold its budget slot until some later run, and
// nothing guarantees one comes — a quiet queue would wedge behind it. A build
// dispatched after the read is stopped by the poll loop, which treats
// cancelled like cancelling. cancelBrokenPathsInSet, supersede, and
// cancelAllPaths are the three reasons to ask.
func markCancelling(set *entity.SpeculationPathSet, nowMs int64, undispatched map[string]bool, keep func(entity.SpeculationPathEntry) bool) bool {
	changed := false
	for i := range set.Paths {
		entry := &set.Paths[i]
		if entry.Status.IsTerminal() || entry.Status == entity.SpeculationPathStatusCancelling {
			continue
		}
		if keep(*entry) {
			continue
		}
		entry.Status = entity.SpeculationPathStatusCancelling
		if undispatched[entry.ID] {
			entry.Status = entity.SpeculationPathStatusCancelled
		}
		entry.UpdatedAtMs = nowMs
		changed = true
	}
	return changed
}

// cancelBrokenPathsInSet stops every in-flight path with a broken assumption.
// Those guesses can no longer come true, so their builds are only spending
// budget.
func cancelBrokenPathsInSet(set *entity.SpeculationPathSet, snap snapshot, nowMs int64) bool {
	return markCancelling(set, nowMs, snap.undispatched, func(entry entity.SpeculationPathEntry) bool {
		return !assumptionBroken(entry.Path, snap)
	})
}

// supersede stops every path other than the winner once the head can land.
// Its live siblings cannot help any more but still hold CI slots the rest of
// the queue could use.
func supersede(set *entity.SpeculationPathSet, winnerID string, nowMs int64, undispatched map[string]bool) bool {
	return markCancelling(set, nowMs, undispatched, func(entry entity.SpeculationPathEntry) bool {
		return entry.ID == winnerID
	})
}

// cancelAllPaths stops every path that is still running. Used when the head
// itself was cancelled by the user, so no path can help it any more.
func cancelAllPaths(set *entity.SpeculationPathSet, nowMs int64, undispatched map[string]bool) bool {
	return markCancelling(set, nowMs, undispatched, func(entity.SpeculationPathEntry) bool {
		return false
	})
}

// allPathsStopped reports whether none of the head's paths still holds a
// build. A cancelling path has not stopped: its build occupies CI until an
// observation records it terminal.
func allPathsStopped(set entity.SpeculationPathSet) bool {
	for _, entry := range set.Paths {
		if !entry.Status.IsTerminal() {
			return false
		}
	}
	return true
}
