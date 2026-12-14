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
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/uber-go/tally"
	"github.com/uber/submitqueue/stovepipe/entity"
	"github.com/uber/submitqueue/stovepipe/extension/sourcecontrol"
	sourcemock "github.com/uber/submitqueue/stovepipe/extension/sourcecontrol/mock"
	"go.uber.org/mock/gomock"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

func TestNearestGreenLookupLogsUnexpectedCause(t *testing.T) {
	ctx := context.Background()
	core, observed := observer.New(zap.ErrorLevel)
	sources := sourcemock.NewMockFactory(gomock.NewController(t))
	controller := NewNearestGreenChangeController(zap.New(core).Sugar(), tally.NoopScope, nil, sources, []string{"repo/main"})
	req := entity.NearestGreenChangeRequest{Queue: "repo/main", ChangeURI: "A", Project: "payments"}
	outage := errors.New("source provider unavailable")
	gomock.InOrder(
		sources.EXPECT().For(sourcecontrol.Config{QueueName: req.Queue}).Return(nil, sourcecontrol.ErrNotFound),
		sources.EXPECT().For(sourcecontrol.Config{QueueName: req.Queue}).Return(nil, outage),
	)
	_, err := controller.GetNearestGreenChange(ctx, req)
	require.ErrorIs(t, err, sourcecontrol.ErrNotFound)
	require.Zero(t, observed.Len())
	_, err = controller.GetNearestGreenChange(ctx, req)
	require.ErrorIs(t, err, outage)
	require.Equal(t, 1, observed.Len())
	fields := observed.All()[0].ContextMap()
	require.Equal(t, req.Queue, fields["queue"])
	require.Equal(t, req.ChangeURI, fields["change_uri"])
	require.Equal(t, req.Project, fields["project"])
	require.Contains(t, fields["error"], outage.Error())
}

func TestNearestGreenLookupRejectsUnconfiguredQueueBeforeResolvingProviders(t *testing.T) {
	sources := sourcemock.NewMockFactory(gomock.NewController(t))
	controller := NewNearestGreenChangeController(zap.NewNop().Sugar(), tally.NoopScope, nil, sources, []string{"repo/main"})
	_, err := controller.GetNearestGreenChange(context.Background(), entity.NearestGreenChangeRequest{
		Queue: "repo/unknown", ChangeURI: "A", Project: "payments",
	})
	require.ErrorIs(t, err, sourcecontrol.ErrNotFound)
}

func TestNearestGreenLookupDoesNotLogPositionLagAsFailure(t *testing.T) {
	core, observed := observer.New(zap.ErrorLevel)
	sources := sourcemock.NewMockFactory(gomock.NewController(t))
	controller := NewNearestGreenChangeController(zap.New(core).Sugar(), tally.NoopScope, nil, sources, []string{"repo/main"})
	lag := sourcecontrol.WrapTrunkPositionUnavailable(errors.New("position map behind ref"))
	sources.EXPECT().For(sourcecontrol.Config{QueueName: "repo/main"}).Return(nil, lag)
	_, err := controller.GetNearestGreenChange(context.Background(), entity.NearestGreenChangeRequest{
		Queue: "repo/main", ChangeURI: "A", Project: "payments",
	})
	require.True(t, sourcecontrol.IsTrunkPositionUnavailable(err))
	require.False(t, sourcecontrol.IsNotFound(err))
	require.Zero(t, observed.Len())
}
