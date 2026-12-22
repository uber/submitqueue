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

// Package build holds the build-stage queue controller. It consumes BuildRequest
// messages (a request id), reloads the Request, triggers the build-runner for
// the scope process already decided, persists a Build row, and publishes the
// build id to buildsignal and buildanalysis.
package build

import (
	"context"
	"errors"
	"fmt"
	"math"

	"github.com/uber-go/tally"
	entityqueue "github.com/uber/submitqueue/platform/base/messagequeue"
	"github.com/uber/submitqueue/platform/consumer"
	"github.com/uber/submitqueue/platform/errs"
	"github.com/uber/submitqueue/platform/metrics"
	"github.com/uber/submitqueue/platform/publish"
	"github.com/uber/submitqueue/stovepipe/core/loader"
	stovepipemq "github.com/uber/submitqueue/stovepipe/core/messagequeue"
	"github.com/uber/submitqueue/stovepipe/core/requestlog"
	"github.com/uber/submitqueue/stovepipe/entity"
	"github.com/uber/submitqueue/stovepipe/extension/buildrunner"
	"github.com/uber/submitqueue/stovepipe/extension/storage"
	"go.uber.org/zap"
)

// Controller consumes BuildRequest messages, reloads the referenced Request,
// triggers a build for its already-decided scope, and publishes the resulting
// build id to status polling and analysis. Implements consumer.Controller.
type Controller struct {
	logger        *zap.SugaredLogger
	metricsScope  tally.Scope
	stores        storage.Factory
	materializer  requestlog.Materializer
	buildRunners  buildrunner.Factory
	registry      consumer.TopicRegistry
	topicKey      consumer.TopicKey
	consumerGroup string
}

// _opName is the metric operation name shared by every emit in this file.
const _opName = "build"

// NewController creates a new build controller.
func NewController(
	logger *zap.SugaredLogger,
	scope tally.Scope,
	stores storage.Factory,
	materializer requestlog.Materializer,
	buildRunners buildrunner.Factory,
	registry consumer.TopicRegistry,
	topicKey consumer.TopicKey,
	consumerGroup string,
) *Controller {
	return &Controller{
		logger:        logger.Named("build_controller"),
		metricsScope:  scope.SubScope("build_controller"),
		stores:        stores,
		materializer:  materializer,
		buildRunners:  buildRunners,
		registry:      registry,
		topicKey:      topicKey,
		consumerGroup: consumerGroup,
	}
}

// Process reloads the request referenced by the delivery, triggers a build for
// its decided scope, and publishes the build id to buildsignal. Returns nil to
// ack (success) or an error to nack (retry) / reject (DLQ).
func (c *Controller) Process(ctx context.Context, delivery consumer.Delivery) error {
	msg := delivery.Message()

	br := &stovepipemq.BuildRequest{}
	if err := stovepipemq.Unmarshal(msg.Payload, br); err != nil {
		metrics.NamedCounter(c.metricsScope, _opName, "deserialize_errors", 1, metrics.TagsFromContext(ctx)...)
		// Non-retryable: a malformed message will never succeed regardless of retries.
		return fmt.Errorf("failed to deserialize build request: %w", err)
	}
	if err := entity.ValidateRequestID(br.GetId()); err != nil {
		return fmt.Errorf("invalid message identity: %w", err)
	}
	if err := entityqueue.ValidatePayloadQueue(msg, br.GetQueueName()); err != nil {
		return fmt.Errorf("invalid message identity: %w", err)
	}
	store, err := c.stores.For(storage.Config{QueueName: br.GetQueueName()})
	if err != nil {
		metrics.NamedCounter(c.metricsScope, _opName, "storage_resolve_errors", 1, metrics.TagsFromContext(ctx)...)
		// Non-retryable: a missing or unresolvable queue is a malformed message.
		return fmt.Errorf("failed to resolve storage for queue %q: %w", br.GetQueueName(), err)
	}

	request, err := c.loadRequest(ctx, store, br.Id)
	if err != nil {
		metrics.NamedCounter(c.metricsScope, _opName, "storage_errors", 1, metrics.TagsFromContext(ctx)...)
		return err
	}

	// The payload's queue must match the request's authoritative queue; a
	// mismatch is a malformed message. Non-retryable — reject to the DLQ.
	if br.GetQueueName() != "" && br.GetQueueName() != request.Queue {
		metrics.NamedCounter(c.metricsScope, _opName, "queue_mismatch", 1, metrics.TagsFromContext(ctx)...)
		return fmt.Errorf("payload queue %q does not match queue %q of request %d", br.GetQueueName(), request.Queue, request.ID)
	}

	// A redelivery after the build outcome was already recorded, or after process
	// superseded the head, must not start a fresh build.
	if request.State.IsTerminal() {
		return nil
	}

	buildRunner, err := c.buildRunners.For(buildrunner.Config{QueueName: request.Queue})
	if err != nil {
		// A queue with no registered builder is a config error.
		return fmt.Errorf("failed to resolve build runner for queue %s: %w", request.Queue, err)
	}

	// process decided the scope; build never re-derives incremental-vs-full.
	if request.BuildStrategy == entity.BuildStrategyUnknown {
		metrics.NamedCounter(c.metricsScope, _opName, "strategy_not_visible", 1, metrics.TagsFromContext(ctx)...)
		return errs.NewRetryableError(fmt.Errorf("request %d has no build strategy yet", request.ID))
	}
	baseURI := ""
	if request.BuildStrategy == entity.BuildStrategyIncrementalSinceGreen {
		baseURI = request.BaseURI
	}

	if request.BuildID == "" {
		buildID, err := buildRunner.Trigger(ctx, baseURI, request.URI, nil)
		if err != nil {
			return fmt.Errorf("failed to trigger build for request %d: %w", request.ID, err)
		}
		build := entity.Build{ID: buildID.ID, RequestID: request.ID, Status: entity.BuildStatusAccepted, Version: 1}
		if err := store.GetBuildStore().Create(ctx, build); errors.Is(err, storage.ErrAlreadyExists) {
			retained, err := loader.ByID(ctx, build.ID, store.GetBuildStore().Get, "existing build")
			if err != nil {
				return err
			}
			if retained.RequestID != request.ID {
				return fmt.Errorf("build %s belongs to another request", build.ID)
			}
		} else if err != nil {
			return fmt.Errorf("failed to persist build %s: %w", build.ID, err)
		}
		request, err = c.associateBuild(ctx, store, request, build.ID)
		if err != nil {
			return err
		}
	}
	if err := c.persistBuildTriggeredLog(ctx, store, request, request.BuildID); err != nil {
		return err
	}

	signalErr := c.publishBuildSignal(ctx, request.BuildID, request.Queue)
	if signalErr != nil {
		signalErr = fmt.Errorf("failed to publish build signal for %s: %w", request.BuildID, signalErr)
	}

	analysisErr := c.publishBuildAnalysis(ctx, request.BuildID, request.Queue)
	if err := errs.Group(signalErr, analysisErr); err != nil {
		return err
	}

	c.logger.Debugw("triggered build",
		"request_id", entity.FormatRequestID(request.ID),
		"build_id", request.BuildID,
		"queue", request.Queue,
		"base_uri", baseURI,
	)
	return nil
}

func (c *Controller) associateBuild(ctx context.Context, store storage.Storage, request entity.Request, buildID string) (entity.Request, error) {
	for request.BuildID == "" {
		if err := ctx.Err(); err != nil {
			return entity.Request{}, err
		}
		if request.Version == math.MaxInt32 {
			return entity.Request{}, fmt.Errorf("request version exhausted")
		}
		next := request
		next.BuildID = buildID
		newVersion := request.Version + 1
		err := store.GetRequestStore().Update(ctx, next, request.Version, newVersion)
		if errors.Is(err, storage.ErrVersionMismatch) {
			request, err = c.loadRequest(ctx, store, request.ID)
			if err != nil {
				return entity.Request{}, err
			}
			continue
		}
		if err != nil {
			return entity.Request{}, fmt.Errorf("associate build with request %d: %w", request.ID, err)
		}
		next.Version = newVersion
		return next, nil
	}
	return request, nil
}

func (c *Controller) persistBuildTriggeredLog(ctx context.Context, store storage.Storage, request entity.Request, buildID string) error {
	log := requestlog.NewRequestEventLog(
		request,
		entity.RequestEventBuildTriggered,
		buildID,
		map[string]string{requestlog.MetadataKeyBuildID: buildID},
	)
	if err := c.materializer.PersistLog(ctx, store, log); err != nil {
		return fmt.Errorf("failed to record build %s trigger for request %d: %w", buildID, request.ID, err)
	}
	return nil
}

// loadRequest returns the request for id.
func (c *Controller) loadRequest(ctx context.Context, store storage.Storage, id int64) (entity.Request, error) {
	return loader.ByID(ctx, id, store.GetRequestStore().Get, "request")
}

// publishBuildSignal publishes buildID to the buildsignal stage, partitioned by
// build id so each build's poll loop runs in its own partition.
//
// The build ID is the message ID with no cause: a build is handed to the poll
// loop once, so a redelivery that re-hands it off is meant to dedup away.
func (c *Controller) publishBuildSignal(ctx context.Context, buildID, queue string) error {
	payload, err := stovepipemq.Marshal(&stovepipemq.BuildSignal{Id: buildID, QueueName: queue})
	if err != nil {
		return fmt.Errorf("failed to serialize build signal: %w", err)
	}

	return publish.Message(ctx, c.registry, stovepipemq.TopicKeyBuildSignal, publish.MessageParams{
		Tenant:       queue,
		ID:           publish.IntentID(buildID),
		Payload:      payload,
		PartitionKey: buildID,
	})
}

// Name returns the controller name for logging and metrics.
func (c *Controller) Name() string {
	return "build"
}

// TopicKey returns the topic key this controller subscribes to.
func (c *Controller) TopicKey() consumer.TopicKey {
	return c.topicKey
}

// ConsumerGroup returns the consumer group for offset tracking.
func (c *Controller) ConsumerGroup() string {
	return c.consumerGroup
}

func (c *Controller) publishBuildAnalysis(ctx context.Context, buildID, queue string) error {
	payload, err := stovepipemq.Marshal(&stovepipemq.BuildAnalysis{Id: buildID, QueueName: queue})
	if err != nil {
		return fmt.Errorf("failed to serialize build analysis: %w", err)
	}

	if err := publish.Message(ctx, c.registry, stovepipemq.TopicKeyBuildAnalysis, publish.MessageParams{
		Tenant:       queue,
		ID:           publish.IntentID(buildID, "started"),
		Payload:      payload,
		PartitionKey: buildID,
	}); err != nil {
		return fmt.Errorf("failed to publish build analysis for %s: %w", buildID, err)
	}

	return nil
}

var _ consumer.Controller = (*Controller)(nil)
