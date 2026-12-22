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

// Package buildanalysis accumulates issue observations during and after builds.
// Build status is read from storage; status polling remains separate.
package buildanalysis

import (
	"context"
	"errors"
	"fmt"
	"strconv"

	"github.com/uber-go/tally"
	entityqueue "github.com/uber/submitqueue/platform/base/messagequeue"
	"github.com/uber/submitqueue/platform/consumer"
	"github.com/uber/submitqueue/platform/metrics"
	"github.com/uber/submitqueue/platform/publish"
	"github.com/uber/submitqueue/stovepipe/core/loader"
	stovepipemq "github.com/uber/submitqueue/stovepipe/core/messagequeue"
	"github.com/uber/submitqueue/stovepipe/core/requestlog"
	"github.com/uber/submitqueue/stovepipe/entity"
	"github.com/uber/submitqueue/stovepipe/extension/buildissue"
	queueconfigprovider "github.com/uber/submitqueue/stovepipe/extension/queueconfig"
	"github.com/uber/submitqueue/stovepipe/extension/storage"
	"go.uber.org/zap"
	"google.golang.org/protobuf/proto"
)

// Controller accumulates build issues while builds run and after completion.
// Terminal analysis must persist all build issues and its completion event before acknowledging.
type Controller struct {
	queueConfigs    queueconfigprovider.Store
	logger          *zap.SugaredLogger
	metricsScope    tally.Scope
	stores          storage.Factory
	materializer    requestlog.Materializer
	registry        consumer.TopicRegistry
	detectorFactory buildissue.DetectorFactory
	topicKey        consumer.TopicKey
	consumerGroup   string
}

func NewController(
	logger *zap.SugaredLogger,
	scope tally.Scope,
	stores storage.Factory,
	queueConfigs queueconfigprovider.Store,
	materializer requestlog.Materializer,
	detectorFactory buildissue.DetectorFactory,
	registry consumer.TopicRegistry,
	topicKey consumer.TopicKey,
	consumerGroup string,
) *Controller {
	return &Controller{
		queueConfigs:    queueConfigs,
		logger:          logger.Named("buildanalysis_controller"),
		metricsScope:    scope.SubScope("buildanalysis_controller"),
		stores:          stores,
		materializer:    materializer,
		registry:        registry,
		detectorFactory: detectorFactory,
		topicKey:        topicKey,
		consumerGroup:   consumerGroup,
	}
}

// Process persists detected issues and holds while further analysis is needed.
// Errors use normal queue retry or DLQ handling; partial writes are safe to retry.
func (c *Controller) Process(ctx context.Context, delivery consumer.Delivery) (retErr error) {
	op := metrics.Begin(c.metricsScope, "process", metrics.LongLatencyBuckets, metrics.TagsFromContext(ctx)...)
	defer func() { op.Complete(retErr) }()

	msg := delivery.Message()
	analysis := &stovepipemq.BuildAnalysis{}
	if err := stovepipemq.Unmarshal(msg.Payload, analysis); err != nil {
		return fmt.Errorf("failed to deserialize build analysis: %w", err)
	}

	if err := entityqueue.ValidatePayloadQueue(msg, analysis.GetQueueName()); err != nil {
		return fmt.Errorf("invalid message identity: %w", err)
	}

	if analysis.GetId() == "" {
		return fmt.Errorf("build analysis requires a build ID")
	}
	if msg.PartitionKey != analysis.GetId() {
		return fmt.Errorf("build analysis must be partitioned by build %q", analysis.GetId())
	}

	cfg, err := c.queueConfigs.Get(ctx, analysis.GetQueueName())
	if err != nil {
		return fmt.Errorf("load queue configuration: %w", err)
	}

	store, err := c.stores.For(storage.Config{QueueName: analysis.GetQueueName()})
	if err != nil {
		return fmt.Errorf("failed to resolve storage for queue %q: %w", analysis.GetQueueName(), err)
	}

	build, err := loader.ByID(ctx, analysis.GetId(), store.GetBuildStore().Get, "build")
	if err != nil {
		return err
	}

	request, err := loader.ByID(ctx, build.RequestID, store.GetRequestStore().Get, "request")
	if err != nil {
		return err
	}

	if request.Queue != analysis.GetQueueName() {
		return fmt.Errorf("request queue %q does not match analysis queue %q", request.Queue, analysis.GetQueueName())
	}
	if request.TerminalBuildID != "" && request.TerminalBuildID != build.ID {
		return nil
	}

	buildAnalysisAbandonedLog := requestlog.NewRequestEventLog(request, entity.RequestEventBuildAnalysisAbandoned, build.ID, nil)
	_, err = store.GetRequestLogStore().Get(ctx, request.ID, buildAnalysisAbandonedLog.ID)
	if err == nil {
		return nil
	}
	if !errors.Is(err, storage.ErrNotFound) {
		return fmt.Errorf("read abandoned build analysis: %w", err)
	}

	// The Build may finish between the initial Build read and the Request read.
	// Recheck its status so stopping here does not skip final analysis.
	if !build.Status.IsTerminal() && request.State.IsTerminal() {
		build, err = loader.ByID(ctx, analysis.GetId(), store.GetBuildStore().Get, "build")
		if err != nil {
			return err
		}

		if !build.Status.IsTerminal() {
			c.logger.Warnw("stopping analysis for a terminal request with nonterminal build",
				"queue", request.Queue, "build_id", build.ID, "request_id", entity.FormatRequestID(request.ID), "request_state", string(request.State))
			buildAnalysisAbandonedLog := requestlog.NewRequestEventLog(request, entity.RequestEventBuildAnalysisAbandoned, build.ID,
				map[string]string{requestlog.MetadataKeyBuildID: build.ID})
			return c.materializer.PersistLog(ctx, store, buildAnalysisAbandonedLog)
		}
	}

	detector, err := c.detectorFactory.For(buildissue.DetectorConfig{QueueName: analysis.GetQueueName()})
	if err != nil {
		return fmt.Errorf("failed to resolve issue detector for queue %q: %w", analysis.GetQueueName(), err)
	}

	detection, err := detector.Detect(ctx, entity.BuildID{ID: build.ID})
	if err != nil {
		return fmt.Errorf("failed to detect issues for build %q: %w", build.ID, err)
	}

	issueStore := store.GetBuildIssueStore()
	for _, issue := range detection.Issues {
		if err := issueStore.Create(ctx, build.ID, issue); err != nil && !errors.Is(err, storage.ErrAlreadyExists) {
			return fmt.Errorf("failed to persist build issue build=%q task=%q unit=%q: %w", build.ID, issue.TaskID, issue.UnitID, err)
		}
	}

	hold := !build.Status.IsTerminal()
	complete := false
	if build.Status.IsTerminal() {
		// Build status can become terminal before buildsignal records the winning build.
		request, err = loader.ByID(ctx, build.RequestID, store.GetRequestStore().Get, "request")
		if err != nil {
			return err
		}
		if request.Queue != analysis.GetQueueName() {
			return fmt.Errorf("request queue %q does not match analysis queue %q", request.Queue, analysis.GetQueueName())
		}
		if request.TerminalBuildID != "" && request.TerminalBuildID != build.ID {
			return nil
		}
		complete = request.TerminalBuildID == build.ID
		hold = !complete && !request.State.IsTerminal()
	}

	if complete {
		if err := c.retainCompletedAnalysis(ctx, store, request, build.ID, detection); err != nil {
			return fmt.Errorf("retain completed analysis for build %q: %w", build.ID, err)
		}
		switch request.State {
		case entity.RequestStateSucceeded, entity.RequestStateFailed:
			projectAnalysisEnabled := cfg.Stages.ProjectAnalysis.Enabled
			if request.ProjectAnalysisEnabled != nil {
				projectAnalysisEnabled = *request.ProjectAnalysisEnabled
			}
			var (
				topic   stovepipemq.TopicKey
				message proto.Message
			)
			if projectAnalysisEnabled {
				topic = stovepipemq.TopicKeyProjectAnalysis
				message = &stovepipemq.ProjectAnalysis{Id: request.ID, QueueName: request.Queue}
			} else {
				topic = stovepipemq.TopicKeyRecord
				message = &stovepipemq.Record{Id: request.ID, QueueName: request.Queue}
			}
			payload, err := stovepipemq.Marshal(message)
			if err != nil {
				return fmt.Errorf("serialize %s request: %w", topic, err)
			}
			if err := publish.Message(ctx, c.registry, topic, publish.MessageParams{
				Tenant: request.Queue, ID: publish.IntentID(entity.FormatRequestID(request.ID)), Payload: payload, PartitionKey: entity.FormatRequestID(request.ID),
			}); err != nil {
				return err
			}
		}
		c.logger.Debugw("terminal issue analysis ready", "queue", request.Queue, "request_id", entity.FormatRequestID(request.ID), "build_id", build.ID, "issue_count", len(detection.Issues))
	}

	if !complete && request.State.IsTerminal() {
		buildAnalysisAbandonedLog := requestlog.NewRequestEventLog(request, entity.RequestEventBuildAnalysisAbandoned, build.ID,
			map[string]string{requestlog.MetadataKeyBuildID: build.ID})
		return c.materializer.PersistLog(ctx, store, buildAnalysisAbandonedLog)
	}

	if hold {
		delivery.Hold(cfg.Stages.BuildAnalysis.PollDelayMs)
	}

	c.logger.Debugw("build analysis pass complete",
		"queue", analysis.GetQueueName(),
		"build_id", build.ID,
		"status", string(build.Status),
		"observed_issue_count", len(detection.Issues),
	)

	return nil
}

func (c *Controller) retainCompletedAnalysis(ctx context.Context, store storage.Storage, request entity.Request, buildID string, detection buildissue.Detection) error {
	log := requestlog.NewRequestEventLog(request, entity.RequestEventBuildAnalysisCompleted, buildID,
		map[string]string{
			requestlog.MetadataKeyBuildID:            buildID,
			requestlog.MetadataKeyIssueCount:         strconv.Itoa(len(detection.Issues)),
			requestlog.MetadataKeyValidationComplete: strconv.FormatBool(detection.ValidationComplete),
		})
	history := store.GetRequestLogStore()
	retained, err := history.Get(ctx, request.ID, log.ID)
	if errors.Is(err, storage.ErrNotFound) {
		persistErr := c.materializer.PersistLog(ctx, store, log)
		if persistErr == nil {
			return nil
		}
		// A concurrent delivery or uncertain write may have retained the first snapshot.
		retained, err = history.Get(ctx, request.ID, log.ID)
		if errors.Is(err, storage.ErrNotFound) {
			return persistErr
		}
		if err != nil {
			// Until the reload succeeds, the write outcome is unknown. Classify the
			// reload failure and keep the original write error for diagnosis.
			return fmt.Errorf("reload completed analysis history after persistence failure (%v): %w", persistErr, err)
		}
	}
	if err != nil {
		return fmt.Errorf("load completed analysis history: %w", err)
	}
	if retainedCount, ok := retained.Metadata[requestlog.MetadataKeyIssueCount]; ok {
		if retainedCount != log.Metadata[requestlog.MetadataKeyIssueCount] {
			c.logger.Warnw("terminal analysis issue count differs from retained completion",
				"queue", request.Queue, "request_id", entity.FormatRequestID(request.ID), "build_id", buildID,
				"retained_issue_count", retainedCount, "observed_issue_count", len(detection.Issues))
		}
	}
	for _, key := range []string{requestlog.MetadataKeyIssueCount, requestlog.MetadataKeyValidationComplete} {
		if value, ok := retained.Metadata[key]; ok {
			log.Metadata[key] = value
		} else {
			delete(log.Metadata, key)
		}
	}
	return c.materializer.PersistLog(ctx, store, log)
}

func (c *Controller) Name() string { return "buildanalysis" }

func (c *Controller) TopicKey() consumer.TopicKey { return c.topicKey }

func (c *Controller) ConsumerGroup() string { return c.consumerGroup }

var _ consumer.Controller = (*Controller)(nil)
