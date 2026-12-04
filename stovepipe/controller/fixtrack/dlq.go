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

package fixtrack

import (
	"context"

	entityqueue "github.com/uber/submitqueue/platform/base/messagequeue"
	"github.com/uber/submitqueue/platform/consumer"
	"github.com/uber/submitqueue/stovepipe/core/fixhistory"
	mq "github.com/uber/submitqueue/stovepipe/core/messagequeue"
	"github.com/uber/submitqueue/stovepipe/core/requestlog"
	"github.com/uber/submitqueue/stovepipe/entity"
	"github.com/uber/submitqueue/stovepipe/extension/storage"
	"go.uber.org/zap"
)

type terminalController struct {
	logger *zap.SugaredLogger
	stores storage.Factory
	logs   requestlog.Materializer
	topic  consumer.TopicKey
	group  string
}

// NewDLQController retains terminal evidence without re-invoking the executor. The host must retry storage errors.
func NewDLQController(logger *zap.SugaredLogger, stores storage.Factory, logs requestlog.Materializer, topic consumer.TopicKey, group string) consumer.Controller {
	return &terminalController{logger: logger, stores: stores, logs: logs, topic: topic, group: group}
}
func (c *terminalController) Name() string                { return string(c.topic) }
func (c *terminalController) TopicKey() consumer.TopicKey { return c.topic }
func (c *terminalController) ConsumerGroup() string       { return c.group }
func (c *terminalController) Process(ctx context.Context, delivery consumer.Delivery) error {
	msg := delivery.Message()
	var key mq.FixTrack
	if err := mq.Unmarshal(msg.Payload, &key); err != nil || entityqueue.ValidatePayloadQueue(msg, key.QueueName) != nil || key.ExecutorId == "" || key.FixId == "" {
		c.logger.Errorw("discarding malformed fix tracking dead letter", "message_id", msg.ID)
		return nil
	}
	scoped, err := c.stores.For(storage.Config{QueueName: key.QueueName})
	if err != nil {
		return err
	}
	store := scoped.GetFixReportStore()
	snapshot, err := store.GetTrackingState(ctx, key.ExecutorId, key.FixId)
	if storage.IsNotFound(err) {
		c.logger.Warnw("no callback for dead letter", "queue", key.QueueName, "executor_id", key.ExecutorId, "fix_id", key.FixId)
		return nil
	}
	if err != nil {
		return err
	}
	if err := fixhistory.ProjectAvailability(ctx, scoped, c.logs, key.QueueName, key.ExecutorId, key.FixId, snapshot.Availability); err != nil {
		return err
	}
	progress := reportProgress(snapshot, key.ReportId)
	if progress.State != "" && progress.State != entity.FixStatePending {
		return nil
	}
	// Another report can own the shared snapshot; a dead letter cannot create a missing receipt.
	if _, err := store.Get(ctx, key.ExecutorId, key.FixId, key.ReportId); storage.IsNotFound(err) {
		return nil
	} else if err != nil {
		return err
	}
	progress.Checks++
	progress.State, progress.Reason, progress.NextCheckAt = entity.FixStateInconclusive, "tracking_abandoned", 0
	return store.UpdateTrackingState(ctx, key.ExecutorId, key.FixId, withReportProgress(snapshot, key.ReportId, progress), snapshot.Version, snapshot.Version+1)
}
