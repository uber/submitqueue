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

package controller

import (
	"context"
	"errors"
	"fmt"
	"math"

	"github.com/uber-go/tally"
	"github.com/uber/submitqueue/platform/consumer"
	"github.com/uber/submitqueue/platform/extension/counter"
	"github.com/uber/submitqueue/platform/metrics"
	"github.com/uber/submitqueue/platform/publish"
	stovepipemq "github.com/uber/submitqueue/stovepipe/core/messagequeue"
	"github.com/uber/submitqueue/stovepipe/core/queuelog"
	"github.com/uber/submitqueue/stovepipe/core/queuestate"
	"github.com/uber/submitqueue/stovepipe/core/requestlog"
	"github.com/uber/submitqueue/stovepipe/entity"
	"github.com/uber/submitqueue/stovepipe/extension/sourcecontrol"
	"github.com/uber/submitqueue/stovepipe/extension/storage"
	"go.uber.org/zap"
)

// counterDomainRequest names the per-queue sequence that mints request IDs.
const counterDomainRequest = "request"

// IngestController handles ingest business logic for stovepipe: it admits a queue's newly
// observed commit into the validation pipeline.
//
// It resolves the queue's head commit URI via the SourceControl extension, dedups on the
// (queue, URI) pair, persists the Request and its initial log entry via storage, and publishes
// the request ID onto the process stage. Ingestion is idempotent: a re-reported head resolves to
// the already-minted request and republishes it only while it remains accepted.
type IngestController struct {
	logger                    *zap.SugaredLogger
	metricsScope              tally.Scope
	counters                  counter.Factory
	sourceControl             sourcecontrol.Factory
	stores                    storage.Factory
	materializer              requestlog.Materializer
	registry                  consumer.TopicRegistry
	configuredQueues          map[string]struct{}
	queueEnablementController queuestate.TransitionController
}

// NewIngestController creates a new instance of the stovepipe ingest controller. It publishes
// accepted requests to the topic registered under messagequeue.TopicKeyProcess in the registry.
// Queue state is initialized by Ingest; construction performs no storage I/O.
func NewIngestController(
	logger *zap.SugaredLogger,
	scope tally.Scope,
	counters counter.Factory,
	sourceControl sourcecontrol.Factory,
	stores storage.Factory,
	materializer requestlog.Materializer,
	registry consumer.TopicRegistry,
	configuredQueues []string,
) *IngestController {
	queueNames := make(map[string]struct{}, len(configuredQueues))
	for _, queue := range configuredQueues {
		queueNames[queue] = struct{}{}
	}
	return &IngestController{
		logger:                    logger,
		metricsScope:              scope.SubScope("ingest_controller"),
		counters:                  counters,
		sourceControl:             sourceControl,
		stores:                    stores,
		materializer:              materializer,
		registry:                  registry,
		configuredQueues:          queueNames,
		queueEnablementController: queuestate.NewTransitionController(stores, sourceControl, queuelog.NewMaterializer(scope)),
	}
}

// Ingest resolves the queue's head and converges on its existing request or creates one.
// ForceFull upgrades an accepted request before publication; later states reject it.
// Ordinary ingestion republishes accepted requests and preserves their explicit strategy.
// An optional enablement decision records coverage without pausing processing.
func (c *IngestController) Ingest(ctx context.Context, req entity.IngestRequest) (result entity.IngestResult, retErr error) {
	const opName = "ingest"

	op := metrics.Begin(c.metricsScope, opName, metrics.LongLatencyBuckets)
	defer func() { op.Complete(retErr) }()

	if req.Queue == "" {
		return entity.IngestResult{}, fmt.Errorf("requires the request to have a queue name specified: %w", ErrInvalidRequest)
	}
	queue := req.Queue
	if _, ok := c.configuredQueues[queue]; !ok {
		return entity.IngestResult{}, fmt.Errorf("queue %q is not configured: %w", queue, ErrInvalidRequest)
	}

	store, err := c.stores.For(storage.Config{QueueName: queue})
	if err != nil {
		return entity.IngestResult{}, fmt.Errorf("failed to resolve storage for queue %q: %w", queue, err)
	}

	sc, err := c.sourceControl.For(sourcecontrol.Config{QueueName: queue})
	if err != nil {
		return entity.IngestResult{}, fmt.Errorf("failed to resolve source control for queue=%s: %w", queue, err)
	}
	uri, err := sc.Latest(ctx)
	if err != nil {
		if sourcecontrol.IsNotFound(err) {
			return entity.IngestResult{}, fmt.Errorf("could not resolve head for queue=%s: %w: %w", queue, err, ErrInvalidRequest)
		}
		return entity.IngestResult{}, fmt.Errorf("failed to resolve head for queue=%s: %w", queue, err)
	}

	if req.HasEnablement && req.Enablement != entity.QueueEnablementEnabled && req.Enablement != entity.QueueEnablementDisabled {
		return entity.IngestResult{}, fmt.Errorf("unsupported enablement %q: %w", req.Enablement, queuestate.ErrInvalidChange)
	}
	state, err := c.queueEnablementController.Initialize(ctx, queue)
	if err == nil && req.HasEnablement {
		state, err = c.applyEnablementDecision(ctx, queue, req.Enablement, uri)
	}
	if err != nil {
		return entity.IngestResult{}, fmt.Errorf("resolve enablement for queue %q: %w", queue, err)
	}

	// The (queue, URI) mapping is the dedup gate and the source of truth for "does this head
	// have a request id".
	id, err := c.resolveID(ctx, store, queue, uri)
	if err != nil {
		return entity.IngestResult{}, err
	}

	// Ensure the request row exists, healing a prior partial write where the mapping committed
	// but the request did not.
	request, err := c.ensureRequest(ctx, store, id, queue, uri, req.ForceFull)
	if err != nil {
		return entity.IngestResult{}, err
	}

	if !request.State.IsTerminal() {
		if err := store.GetActiveRequestStore().Create(ctx, request.ID); err != nil && !errors.Is(err, storage.ErrAlreadyExists) {
			return entity.IngestResult{}, fmt.Errorf("track active request %d: %w", request.ID, err)
		}
	}

	if request.State == entity.RequestStateAccepted {
		// A strategy update is not another acceptance; retain the original occurrence and timestamp.
		accepted := entity.Request{ID: request.ID, Queue: request.Queue, State: entity.RequestStateAccepted, Version: 1}
		log := requestlog.NewRequestStateLog(accepted, entity.RequestOutcomeReasonUnknown)
		if err := c.materializer.PersistLog(ctx, store, log); err != nil {
			return entity.IngestResult{}, fmt.Errorf("failed to record accepted state for request %d: %w", id, err)
		}
	}

	if err := c.advanceQueueLatestRequestID(ctx, store, queue, id); err != nil {
		return entity.IngestResult{}, err
	}

	// Publish while the request is still pre-pipeline (Accepted). The process consumer is
	// idempotent (keyed on the request id, at-least-once), so re-publishing on a retry or a
	// duplicate report is safe and closes the "request created but publish failed" gap. Once
	// process advances the request past Accepted, ingest stops re-publishing.
	if request.State == entity.RequestStateAccepted {
		if err := c.publishProcess(ctx, id, queue); err != nil {
			return entity.IngestResult{}, fmt.Errorf("failed to publish request %d to process: %w", id, err)
		}
	}

	c.logger.Debugw("ingested request",
		"id", entity.FormatRequestID(request.ID),
		"queue", request.Queue,
		"uri", request.URI,
		"state", request.State,
	)

	return entity.IngestResult{ID: id, Enablement: state}, nil
}

func (c *IngestController) applyEnablementDecision(ctx context.Context, queue string, desired entity.QueueEnablement, uri string) (entity.QueueState, error) {
	for {
		change, err := c.queueEnablementController.Prepare(ctx, queue, desired, uri)
		if err != nil {
			return entity.QueueState{}, err
		}
		applied, err := c.queueEnablementController.Apply(ctx, change)
		if errors.Is(err, storage.ErrVersionMismatch) {
			continue
		}
		return applied, err
	}
}

// resolveID returns the request id mapped to (queue, URI), minting and claiming a new one if the
// pair is not yet mapped. Claiming the mapping is the dedup gate: a concurrent ingest that loses
// the claim re-reads and returns the winner's id, so no orphan request row is created (only the
// minted counter value is spent).
func (c *IngestController) resolveID(ctx context.Context, store storage.Storage, queue, uri string) (int64, error) {
	uriStore := store.GetRequestURIStore()

	if id, err := uriStore.GetIDByURI(ctx, uri); err == nil {
		return id, nil
	} else if !errors.Is(err, storage.ErrNotFound) {
		return 0, fmt.Errorf("failed to look up existing request for queue=%s: %w", queue, err)
	}

	// Mint a request ID within the queue's request sequence.
	queueCounter, err := c.counters.For(counter.Config{QueueName: queue})
	if err != nil {
		return 0, fmt.Errorf("failed to resolve counter for queue=%s: %w", queue, err)
	}
	requestID, err := queueCounter.Next(ctx, counterDomainRequest)
	if err != nil {
		return 0, fmt.Errorf("failed to generate request ID for queue=%s: %w", queue, err)
	}
	if err := entity.ValidateRequestID(requestID); err != nil {
		return 0, fmt.Errorf("generated invalid request ID for queue=%s: %w", queue, err)
	}

	if err := uriStore.Create(ctx, uri, requestID); err != nil {
		if errors.Is(err, storage.ErrAlreadyExists) {
			existing, getErr := uriStore.GetIDByURI(ctx, uri)
			if getErr != nil {
				return 0, fmt.Errorf("failed to resolve raced request for queue=%s: %w", queue, getErr)
			}
			return existing, nil
		}
		return 0, fmt.Errorf("failed to map URI for queue=%s: %w", queue, err)
	}
	return requestID, nil
}

// ensureRequest converges on the request row and applies a full override only while accepted.
func (c *IngestController) ensureRequest(ctx context.Context, store storage.Storage, id int64, queue, uri string, forceFull bool) (entity.Request, error) {
	reqStore := store.GetRequestStore()

	got, err := reqStore.Get(ctx, id)
	if err == nil {
		return c.ensureFullStrategy(ctx, reqStore, got, forceFull)
	}
	if !errors.Is(err, storage.ErrNotFound) {
		return entity.Request{}, fmt.Errorf("failed to load request %d: %w", id, err)
	}

	request := entity.Request{
		ID:      id,
		Queue:   queue,
		URI:     uri,
		State:   entity.RequestStateAccepted,
		Version: 1,
	}
	if forceFull {
		request.BuildStrategy = entity.BuildStrategyFull
	}
	if err := reqStore.Create(ctx, request); err != nil {
		if !errors.Is(err, storage.ErrAlreadyExists) {
			return entity.Request{}, fmt.Errorf("failed to persist request %d: %w", id, err)
		}
		// Raced with a concurrent creator; read the canonical row.
		got, getErr := reqStore.Get(ctx, id)
		if getErr != nil {
			return entity.Request{}, getErr
		}
		return c.ensureFullStrategy(ctx, reqStore, got, forceFull)
	}
	return request, nil
}

func (c *IngestController) ensureFullStrategy(ctx context.Context, reqStore storage.RequestStore, request entity.Request, forceFull bool) (entity.Request, error) {
	if !forceFull {
		return request, nil
	}
	for {
		if request.State != entity.RequestStateAccepted {
			return entity.Request{}, fmt.Errorf("cannot force full request %d in state %q: %w", request.ID, request.State, ErrInvalidRequest)
		}
		if request.BuildStrategy == entity.BuildStrategyFull && request.BaseURI == "" {
			return request, nil
		}
		if request.Version == math.MaxInt32 {
			return entity.Request{}, fmt.Errorf("request version exhausted")
		}
		updated := request
		updated.BuildStrategy = entity.BuildStrategyFull
		updated.BaseURI = ""
		newVersion := request.Version + 1
		if err := reqStore.Update(ctx, updated, request.Version, newVersion); err != nil {
			if errors.Is(err, storage.ErrVersionMismatch) {
				got, getErr := reqStore.Get(ctx, request.ID)
				if getErr != nil {
					return entity.Request{}, fmt.Errorf("failed to reload request %d after version mismatch: %w", request.ID, getErr)
				}
				request = got
				continue
			}
			return entity.Request{}, fmt.Errorf("failed to force full request %d: %w", request.ID, err)
		}
		updated.Version = newVersion
		return updated, nil
	}
}

// ensureQueue returns the queue row for name, creating it if it does not yet exist.
// A concurrent creator (ErrAlreadyExists) is resolved by re-reading the canonical row.
func (c *IngestController) ensureQueue(ctx context.Context, store storage.Storage, name string) (entity.Queue, error) {
	queueStore := store.GetQueueStore()

	got, err := queueStore.Get(ctx, name)
	if err == nil {
		return got, nil
	}
	if !errors.Is(err, storage.ErrNotFound) {
		return entity.Queue{}, fmt.Errorf("failed to load queue %s: %w", name, err)
	}

	queue := entity.Queue{
		Name:    name,
		Version: 1,
	}
	if err := queueStore.Create(ctx, queue); err != nil {
		if !errors.Is(err, storage.ErrAlreadyExists) {
			return entity.Queue{}, fmt.Errorf("failed to persist queue %s: %w", name, err)
		}
		// Raced with a concurrent creator; read the canonical row.
		return queueStore.Get(ctx, name)
	}
	return queue, nil
}

// advanceQueueLatestRequestID CAS-updates queue.latest_request_id to id when id is newer.
// Retries on optimistic-lock conflicts so concurrent ingests converge.
func (c *IngestController) advanceQueueLatestRequestID(ctx context.Context, store storage.Storage, queue string, id int64) error {
	queueStore := store.GetQueueStore()

	for {
		queueRow, err := c.ensureQueue(ctx, store, queue)
		if err != nil {
			return err
		}
		if queueRow.LatestRequestID != 0 {
			cmp, err := entity.CompareRequestID(id, queueRow.LatestRequestID)
			if err != nil {
				return fmt.Errorf("failed to compare request ids for queue %s: %w", queue, err)
			}
			if cmp <= 0 {
				return nil
			}
		}

		updated := queueRow
		updated.LatestRequestID = id
		newVersion := queueRow.Version + 1
		if err := queueStore.Update(ctx, updated, queueRow.Version, newVersion); err != nil {
			if errors.Is(err, storage.ErrVersionMismatch) {
				continue
			}
			return fmt.Errorf("failed to update queue %s latest_request_id: %w", queue, err)
		}
		return nil
	}
}

// publishProcess publishes the request ID to the process stage, partitioned by queue so a
// queue's requests stay ordered.
//
// The request ID is the message ID with no cause: a request is handed to
// process once, so a redelivery that re-announces it is meant to dedup away.
func (c *IngestController) publishProcess(ctx context.Context, id int64, queue string) error {
	payload, err := stovepipemq.Marshal(&stovepipemq.ProcessRequest{Id: id, QueueName: queue})
	if err != nil {
		return fmt.Errorf("failed to serialize process request: %w", err)
	}

	if err := publish.Message(ctx, c.registry, stovepipemq.TopicKeyProcess, publish.MessageParams{
		Tenant:       queue,
		ID:           publish.IntentID(entity.FormatRequestID(id)),
		Payload:      payload,
		PartitionKey: queue,
	}); err != nil {
		return fmt.Errorf("failed to publish process request: %w", err)
	}
	return nil
}
