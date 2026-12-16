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
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/uber-go/tally"
	"github.com/uber/submitqueue/platform/base/identifier"
	"github.com/uber/submitqueue/submitqueue/entity"
	"github.com/uber/submitqueue/submitqueue/extension/queueconfig"
	qcmock "github.com/uber/submitqueue/submitqueue/extension/queueconfig/mock"
	qpmock "github.com/uber/submitqueue/submitqueue/extension/queuepause/mock"
	"go.uber.org/mock/gomock"
	"go.uber.org/zap"
)

func TestGetQueueStatus(t *testing.T) {
	backendErr := errors.New("backend unavailable")
	tests := []struct {
		name      string
		queue     string
		pause     entity.QueuePause
		configErr error
		pauseErr  error
		wantErr   error
	}{
		{name: "running", queue: "main"},
		{name: "draining", queue: "main", pause: entity.QueuePause{RejectLands: true}},
		{name: "holding", queue: "main", pause: entity.QueuePause{FreezeProcessing: true}},
		{name: "paused with multiline message", queue: "main", pause: entity.QueuePause{RejectLands: true, FreezeProcessing: true, Reason: "**Maintenance**\n\nPlease wait for [updates](https://status.example/)."}},
		{name: "running with stored message", queue: "main", pause: entity.QueuePause{Reason: "Previous maintenance"}},
		{name: "empty queue", wantErr: ErrInvalidRequest},
		{name: "overlong queue", queue: strings.Repeat("q", identifier.MaxQueueNameLength+1), wantErr: ErrInvalidRequest},
		{name: "unknown queue", queue: "unknown", configErr: queueconfig.ErrNotFound},
		{name: "configuration unavailable", queue: "main", configErr: backendErr, wantErr: backendErr},
		{name: "pause unavailable", queue: "main", pauseErr: backendErr, wantErr: backendErr},
		{name: "cancelled read", queue: "main", pauseErr: context.Canceled, wantErr: context.Canceled},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			queueConfigs := qcmock.NewMockStore(ctrl)
			queuePauses := qpmock.NewMockStore(ctrl)
			ctx := context.Background()
			if tt.wantErr != ErrInvalidRequest {
				configRead := queueConfigs.EXPECT().Get(ctx, tt.queue).Return(entity.QueueConfig{Name: tt.queue}, tt.configErr)
				if tt.configErr == nil {
					queuePauses.EXPECT().Get(ctx, tt.queue).Return(tt.pause, tt.pauseErr).After(configRead)
				}
			}
			c := NewQueueStatusController(zap.NewNop().Sugar(), tally.NoopScope, queueConfigs, queuePauses)
			before := time.Now().UnixMilli()
			got, err := c.GetQueueStatus(ctx, tt.queue)
			after := time.Now().UnixMilli()
			if tt.configErr == queueconfig.ErrNotFound {
				require.Error(t, err)
				assert.True(t, IsUnrecognizedQueue(err))
				assert.Zero(t, got)
				return
			}
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				assert.Zero(t, got)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.queue, got.Queue)
			assert.Equal(t, tt.pause.RejectLands, got.RejectLands)
			assert.Equal(t, tt.pause.FreezeProcessing, got.FreezeProcessing)
			assert.Equal(t, tt.pause.Reason, got.Reason)
			assert.GreaterOrEqual(t, got.ObservedAtMs, before)
			assert.LessOrEqual(t, got.ObservedAtMs, after)
		})
	}
}
