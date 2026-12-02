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

package consumer

import (
	"context"
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/uber-go/tally"
	entityqueue "github.com/uber/submitqueue/platform/base/messagequeue"
	"github.com/uber/submitqueue/platform/errs"
	consumergatenoop "github.com/uber/submitqueue/platform/extension/consumergate/noop"
	queuemock "github.com/uber/submitqueue/platform/extension/messagequeue/mock"
	"go.uber.org/mock/gomock"
	"go.uber.org/zap"
)

type cooldownError struct{ at int64 }

func (e cooldownError) Error() string    { return "dependency throttled" }
func (e cooldownError) RetryAtMs() int64 { return e.at }

func TestConsumer_DependencyCooldown(t *testing.T) {
	for _, tt := range []struct {
		name                     string
		delay                    time.Duration
		permanent, postponeFails bool
	}{
		{name: "wait then succeed", delay: time.Hour},
		{name: "expired deadline uses nack", delay: -time.Second},
		{name: "permanent override uses reject", delay: time.Hour, permanent: true},
		{name: "failed postpone leaves delivery in flight", delay: time.Hour, postponeFails: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctrl := gomock.NewController(t)
				c := New(zap.NewNop().Sugar(), tally.NoopScope, TopicRegistry{}, errs.NewClassifierProcessor(), consumergatenoop.New()).(*consumer)
				deadline := time.Now().Add(tt.delay).UnixMilli()
				cause := fmt.Errorf("provider: %w", cooldownError{at: deadline})
				processErr := errs.NewRetryableDependencyError(cause)
				if tt.permanent {
					processErr = errs.NewUserError(cause)
				}
				handler := &testController{}
				setupController(handler, "test", testTopicKeyValidate, "group", func(context.Context, Delivery) error { return processErr })
				msg := entityqueue.NewMessage("cooldown", nil, "partition", nil)
				msg.Tenant = testTenant
				d := queuemock.NewMockDelivery(ctrl)
				d.EXPECT().Message().Return(msg).AnyTimes()
				d.EXPECT().Metadata().Return(nil).AnyTimes()
				d.EXPECT().Attempt().Return(3).AnyTimes()
				d.EXPECT().ReceivedAt().Return(time.Now().UnixMilli()).AnyTimes()
				d.EXPECT().DeliveryID().Return(msg.ID).AnyTimes()
				switch {
				case tt.permanent:
					d.EXPECT().Reject(gomock.Any(), gomock.Any()).Return(nil)
				case tt.delay <= 0:
					d.EXPECT().Nack(gomock.Any(), gomock.Any()).Return(nil)
				case tt.postponeFails:
					d.EXPECT().Postpone(gomock.Any(), tt.delay.Milliseconds()).Return(fmt.Errorf("storage unavailable"))
				default:
					d.EXPECT().Postpone(gomock.Any(), tt.delay.Milliseconds()).Return(nil)
				}
				c.processDelivery(context.Background(), handler, d, tally.NoopScope)
				if tt.delay > 0 && !tt.permanent && !tt.postponeFails {
					// Virtual time advances without wall-clock sleeping; model the queue's redelivery at the deadline.
					time.Sleep(tt.delay)
					require.Equal(t, deadline, time.Now().UnixMilli())
					processErr = nil
					d.EXPECT().Ack(gomock.Any()).Return(nil)
					c.processDelivery(context.Background(), handler, d, tally.NoopScope)
				}
			})
		})
	}
}
