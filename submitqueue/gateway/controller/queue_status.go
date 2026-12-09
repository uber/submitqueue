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

package controller

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/uber-go/tally"
	"github.com/uber/submitqueue/platform/errs"
	"github.com/uber/submitqueue/platform/metrics"
	"github.com/uber/submitqueue/submitqueue/entity"
	"github.com/uber/submitqueue/submitqueue/extension/queueconfig"
	"github.com/uber/submitqueue/submitqueue/extension/queuepause"
	"go.uber.org/zap"
)

// QueueStatusController reads the pause switches of one configured queue.
type QueueStatusController interface {
	GetQueueStatus(ctx context.Context, queue string) (entity.QueueStatus, error)
}

var _ QueueStatusController = (*queueStatusController)(nil)

type queueStatusController struct {
	logger       *zap.SugaredLogger
	metricsScope tally.Scope
	queueConfigs queueconfig.Store
	queuePauses  queuepause.Store
}

// NewQueueStatusController constructs a read-only queue status controller.
func NewQueueStatusController(logger *zap.SugaredLogger, scope tally.Scope, queueConfigs queueconfig.Store, queuePauses queuepause.Store) QueueStatusController {
	return &queueStatusController{
		logger:       logger,
		metricsScope: scope.SubScope("queue_status_controller"),
		queueConfigs: queueConfigs,
		queuePauses:  queuePauses,
	}
}

func (c *queueStatusController) GetQueueStatus(ctx context.Context, queue string) (_ entity.QueueStatus, retErr error) {
	op := metrics.Begin(c.metricsScope, "get_queue_status", metrics.StorageLatencyBuckets)
	defer func() { op.Complete(retErr) }()

	if err := validateQueueIdentifier(queue); err != nil {
		return entity.QueueStatus{}, fmt.Errorf("invalid queue: %w", err)
	}
	if _, err := c.queueConfigs.Get(ctx, queue); err != nil {
		if errors.Is(err, queueconfig.ErrNotFound) {
			return entity.QueueStatus{}, errs.NewUserError(&UnrecognizedQueueError{Queue: queue})
		}
		return entity.QueueStatus{}, fmt.Errorf("failed to look up queue %q: %w", queue, err)
	}
	pause, err := c.queuePauses.Get(ctx, queue)
	if err != nil {
		return entity.QueueStatus{}, fmt.Errorf("failed to read pause state for queue %q: %w", queue, err)
	}
	result := entity.QueueStatus{
		Queue:            queue,
		RejectLands:      pause.RejectLands,
		FreezeProcessing: pause.FreezeProcessing,
		ObservedAtMs:     time.Now().UnixMilli(),
		Reason:           pause.Reason,
	}
	c.logger.Debugw("queue pause switches observed", "queue", queue, "reject_lands", result.RejectLands, "freeze_processing", result.FreezeProcessing)
	return result, nil
}
