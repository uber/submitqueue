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
	"time"

	"github.com/uber-go/tally"
	"github.com/uber/submitqueue/platform/base/id"
	"github.com/uber/submitqueue/platform/consumer"
	"github.com/uber/submitqueue/platform/errs"
	"github.com/uber/submitqueue/platform/extension/counter"
	"github.com/uber/submitqueue/platform/metrics"
	"github.com/uber/submitqueue/platform/publish"
	sqmq "github.com/uber/submitqueue/submitqueue/core/messagequeue"
	"github.com/uber/submitqueue/submitqueue/core/topickey"
	"github.com/uber/submitqueue/submitqueue/entity"
	"github.com/uber/submitqueue/submitqueue/extension/queueconfig"
	"github.com/uber/submitqueue/submitqueue/extension/queuepause"
	requestcore "github.com/uber/submitqueue/submitqueue/gateway/core/request"
	storage "github.com/uber/submitqueue/submitqueue/gateway/extension/storage"
	"go.uber.org/zap"
)

// ErrInvalidRequest is returned when the request fails validation.
// This error should be mapped to codes.InvalidArgument at the gRPC layer.
var ErrInvalidRequest = errs.NewUserError(errors.New("invalid request"))

// IsInvalidRequest returns true if any error in the error chain is ErrInvalidRequest.
func IsInvalidRequest(err error) bool {
	return errors.Is(err, ErrInvalidRequest)
}

// UnrecognizedQueueError indicates the request named a queue that is not
// present in the queue configuration store.
type UnrecognizedQueueError struct {
	Queue string
}

// Error implements the error interface.
func (e *UnrecognizedQueueError) Error() string {
	return fmt.Sprintf("unrecognized queue %q", e.Queue)
}

// IsUnrecognizedQueue returns true if any error in the chain is an
// *UnrecognizedQueueError.
func IsUnrecognizedQueue(err error) bool {
	var target *UnrecognizedQueueError
	return errors.As(err, &target)
}

// QueuePausedError indicates the queue is refusing new land requests.
type QueuePausedError struct {
	Queue string
	// Reason is the operator's explanation for the pause, empty when none was given.
	Reason string
}

// Error implements the error interface.
func (e *QueuePausedError) Error() string {
	msg := fmt.Sprintf("queue %q is paused and not accepting land requests", e.Queue)
	if e.Reason != "" {
		msg += ": " + e.Reason
	}
	return msg
}

// IsQueuePaused returns true if any error in the chain is a *QueuePausedError.
func IsQueuePaused(err error) bool {
	var target *QueuePausedError
	return errors.As(err, &target)
}

// counterDomainRequest names the per-queue sequence that mints request IDs.
const counterDomainRequest = "request"

// LandController handles land business logic for the gateway
type LandController interface {
	Land(ctx context.Context, req entity.LandRequest) (entity.LandResult, error)
}

var _ LandController = (*landController)(nil)

type landController struct {
	logger       *zap.SugaredLogger
	metricsScope tally.Scope
	counters     counter.Factory
	stores       storage.Factory
	materializer *requestcore.Materializer
	queueConfigs queueconfig.Store
	queuePauses  queuepause.Store
	registry     consumer.TopicRegistry
}

// NewLandController creates a new instance of the gateway land controller.
// The controller publishes land requests to the topic registered under
// topickey.TopicKeyStart in the registry.
func NewLandController(logger *zap.SugaredLogger, scope tally.Scope, counters counter.Factory, stores storage.Factory, materializer *requestcore.Materializer, queueConfigs queueconfig.Store, queuePauses queuepause.Store, registry consumer.TopicRegistry) LandController {
	return &landController{
		logger:       logger,
		metricsScope: scope.SubScope("land_controller"),
		counters:     counters,
		stores:       stores,
		materializer: materializer,
		queueConfigs: queueConfigs,
		queuePauses:  queuePauses,
		registry:     registry,
	}
}

// Land handles the land request and returns the ID assigned to the accepted request.
func (c *landController) Land(ctx context.Context, req entity.LandRequest) (result entity.LandResult, retErr error) {
	const opName = "land"

	op := metrics.Begin(c.metricsScope, opName, metrics.StorageLatencyBuckets)
	defer func() { op.Complete(retErr) }()

	// Validate provider-agnostic request constraints before allocating an sqid.
	if err := validateQueueIdentifier(req.Queue); err != nil {
		return entity.LandResult{}, fmt.Errorf("invalid queue: %w", err)
	}
	if err := validateChangeURIs(req.Change.URIs); err != nil {
		return entity.LandResult{}, fmt.Errorf("invalid change URIs: %w", err)
	}

	if _, err := c.materializer.ParseChange(req.Change); err != nil {
		return entity.LandResult{}, fmt.Errorf("invalid Change identity: %v: %w", err, ErrInvalidRequest)
	}

	queue := req.Queue
	if _, err := c.queueConfigs.Get(ctx, queue); err != nil {
		if errors.Is(err, queueconfig.ErrNotFound) {
			return entity.LandResult{}, errs.NewUserError(&UnrecognizedQueueError{Queue: queue})
		}
		return entity.LandResult{}, fmt.Errorf("failed to look up queue %q: %w", queue, err)
	}

	// A failed read fails the land: an unreadable pause state must not let a paused queue accept work.
	pauseState, err := c.queuePauses.Get(ctx, queue)
	if err != nil {
		return entity.LandResult{}, fmt.Errorf("failed to read pause state for queue=%s: %w", queue, err)
	}
	if pauseState.RejectLands {
		return entity.LandResult{}, errs.NewUserError(&QueuePausedError{Queue: queue, Reason: pauseState.Reason})
	}

	// Generate a queue-scoped request ID for the land request.
	// The inbound entity arrives with an empty ID; the controller owns minting it.
	stores, err := c.stores.For(storage.Config{QueueName: queue})
	if err != nil {
		return entity.LandResult{}, fmt.Errorf("failed to resolve storage for queue=%s: %w", queue, err)
	}
	queueCounter, err := c.counters.For(counter.Config{QueueName: queue})
	if err != nil {
		return entity.LandResult{}, fmt.Errorf("failed to resolve counter for queue=%s: %w", queue, err)
	}
	seq, err := queueCounter.Next(ctx, counterDomainRequest)
	if err != nil {
		return entity.LandResult{}, fmt.Errorf("failed to generate request ID for queue=%s: %w", queue, err)
	}
	req.ID, err = id.FromCounter(seq)
	if err != nil {
		return entity.LandResult{}, fmt.Errorf("generated invalid request ID for queue=%s: %w", queue, err)
	}

	receivedAtMs := time.Now().UnixMilli()
	summary := entity.RequestSummary{
		RequestID:         req.ID,
		Queue:             req.Queue,
		ChangeURIs:        append([]string{}, req.Change.URIs...),
		ReceivedAtMs:      receivedAtMs,
		Status:            entity.RequestStatusAccepting,
		StatusTimestampMs: receivedAtMs,
		Version:           1,
		Metadata:          map[string]string{},
	}
	if err := stores.GetRequestSummaryStore().Create(ctx, summary); err != nil {
		return entity.LandResult{}, fmt.Errorf("failed to create request receipt sqid=%s: %w", req.ID, err)
	}

	// Publish before exposing the request as accepted. A failed publish leaves an
	// internal accepting receipt that public read APIs do not expose.
	if err := c.publishToQueue(ctx, req); err != nil {
		return entity.LandResult{}, fmt.Errorf("failed to publish request to queue: %w", err)
	}

	logEntry := entity.RequestLog{
		RequestID:   req.ID,
		Queue:       req.Queue,
		TimestampMs: receivedAtMs,
		Type:        entity.RequestLogTypeStatus,
		Status:      entity.RequestStatusAccepted,
		Metadata:    map[string]string{},
	}
	if err := c.materializer.PersistLog(ctx, logEntry); err != nil {
		// Publication is the Land success boundary. Later pipeline events repair
		// the accepting projection even if this accepted log is not persisted. If
		// the client retries after losing the response, the orchestrator rejects
		// the new sqid as a duplicate while the original request continues.
		c.logger.Warnw("failed to record accepted status after publishing request",
			"queue", req.Queue,
			"sqid", req.ID,
			"error", err,
		)
		metrics.NamedCounter(c.metricsScope, opName, "accepted_log_failure", 1)
	}

	c.logger.Debugw("request published to queue",
		"queue", req.Queue,
		"sqid", req.ID,
		"change_uris", req.Change.URIs,
		"change_count", len(req.Change.URIs),
		"strategy", string(req.LandStrategy),
		"topic_key", topickey.TopicKeyStart,
	)

	return entity.LandResult{ID: req.ID}, nil
}

// publishToQueue publishes a land request to the request queue for async processing.
func (c *landController) publishToQueue(ctx context.Context, landRequest entity.LandRequest) error {
	payload, err := sqmq.Marshal(sqmq.StartFromLandRequest(landRequest))
	if err != nil {
		return fmt.Errorf("failed to serialize land request: %w", err)
	}

	// Publish the request into the pipeline:
	// - Message ID: landRequest.ID with no cause — a request enters once, so a
	//   retry of this same publish dedups instead of enqueuing it twice
	// - Partition key: landRequest.Queue (ensures ordering per queue)
	if err := publish.Message(ctx, c.registry, topickey.TopicKeyStart, publish.MessageParams{
		Tenant:       landRequest.Queue,
		ID:           publish.IntentID(landRequest.ID),
		Payload:      payload,
		PartitionKey: landRequest.Queue,
	}); err != nil {
		return fmt.Errorf("failed to publish land request message: %w", err)
	}

	return nil
}
