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
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/uber/submitqueue/platform/errs"
	queuemock "github.com/uber/submitqueue/platform/extension/messagequeue/mock"
	"go.uber.org/mock/gomock"
)

func TestProgressReporterReservesVisibility(t *testing.T) {
	ctrl := gomock.NewController(t)
	delivery := queuemock.NewMockDelivery(ctrl)
	var extensions []int64
	delivery.EXPECT().ExtendVisibilityTimeout(gomock.Any(), gomock.Any()).DoAndReturn(
		func(ctx context.Context, durationMs int64) error {
			_, bounded := ctx.Deadline()
			require.True(t, bounded)
			extensions = append(extensions, durationMs)
			return nil
		},
	).AnyTimes()
	reporter, err := NewVisibilityProgressReporter(delivery.ExtendVisibilityTimeout, 60000)
	require.NoError(t, err)
	now := time.Unix(1700000000, 0)
	reporter.(*visibilityProgress).now = func() time.Time { return now }
	ctx := context.Background()

	require.NoError(t, reporter.Checkpoint(ctx))
	require.Equal(t, []int64{60000}, extensions)
	now = now.Add(19 * time.Second)
	require.NoError(t, reporter.Checkpoint(ctx))
	require.Equal(t, []int64{60000}, extensions)
	now = now.Add(time.Second)
	require.NoError(t, reporter.Checkpoint(ctx))
	require.Equal(t, []int64{60000, 60000}, extensions)

	require.NoError(t, reporter.BeforeBlocking(ctx, 1000))
	require.Equal(t, []int64{60000, 60000}, extensions)
	require.NoError(t, reporter.BeforeBlocking(ctx, 120000))
	require.Equal(t, []int64{60000, 60000, 180000}, extensions)
	now = now.Add(21 * time.Second)
	require.NoError(t, reporter.Checkpoint(ctx))
	require.Equal(t, []int64{60000, 60000, 180000}, extensions)
	now = now.Add(120 * time.Second)
	require.NoError(t, reporter.Checkpoint(ctx))
	require.Equal(t, []int64{60000, 60000, 180000, 60000}, extensions)
}

func TestProgressReporterRetainsRenewalFailures(t *testing.T) {
	for _, tt := range []struct {
		name      string
		cause     error
		retryable bool
	}{
		{name: "backend failure", cause: errors.New("backend failure")},
		{name: "renewal deadline", cause: context.DeadlineExceeded, retryable: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			delivery := queuemock.NewMockDelivery(gomock.NewController(t))
			delivery.EXPECT().ExtendVisibilityTimeout(gomock.Any(), int64(60000)).Return(tt.cause)
			reporter, err := NewVisibilityProgressReporter(delivery.ExtendVisibilityTimeout, 60000)
			require.NoError(t, err)

			err = reporter.Checkpoint(context.Background())
			require.ErrorIs(t, err, tt.cause)
			require.Equal(t, tt.retryable, errs.IsRetryable(err))
			require.ErrorIs(t, reporter.Checkpoint(context.Background()), tt.cause)
			require.ErrorIs(t, reporter.BeforeBlocking(context.Background(), 120000), tt.cause)
		})
	}
}

func TestProgressReporterDoesNotReviveExpiredVisibility(t *testing.T) {
	delivery := queuemock.NewMockDelivery(gomock.NewController(t))
	delivery.EXPECT().ExtendVisibilityTimeout(gomock.Any(), int64(60000)).Return(nil)
	reporter, err := NewVisibilityProgressReporter(delivery.ExtendVisibilityTimeout, 60000)
	require.NoError(t, err)
	now := time.Unix(1700000000, 0)
	reporter.(*visibilityProgress).now = func() time.Time { return now }
	require.NoError(t, reporter.Checkpoint(context.Background()))

	now = now.Add(time.Minute)
	err = reporter.Checkpoint(context.Background())

	require.Error(t, err)
	require.True(t, errs.IsRetryable(err))
	require.Error(t, reporter.BeforeBlocking(context.Background(), 120000))
}

func TestProgressReporterBoundsRenewalByRemainingVisibility(t *testing.T) {
	delivery := queuemock.NewMockDelivery(gomock.NewController(t))
	gomock.InOrder(
		delivery.EXPECT().ExtendVisibilityTimeout(gomock.Any(), int64(60000)).Return(nil),
		delivery.EXPECT().ExtendVisibilityTimeout(gomock.Any(), int64(60000)).DoAndReturn(
			func(ctx context.Context, _ int64) error {
				deadline, bounded := ctx.Deadline()
				require.True(t, bounded)
				require.Positive(t, time.Until(deadline))
				require.LessOrEqual(t, time.Until(deadline), 5*time.Second)
				return nil
			},
		),
	)
	reporter, err := NewVisibilityProgressReporter(delivery.ExtendVisibilityTimeout, 60000)
	require.NoError(t, err)
	now := time.Unix(1700000000, 0)
	reporter.(*visibilityProgress).now = func() time.Time { return now }
	require.NoError(t, reporter.Checkpoint(context.Background()))

	now = now.Add(55 * time.Second)
	require.NoError(t, reporter.Checkpoint(context.Background()))
}

func TestProgressReporterConcurrentCheckpoints(t *testing.T) {
	delivery := queuemock.NewMockDelivery(gomock.NewController(t))
	delivery.EXPECT().ExtendVisibilityTimeout(gomock.Any(), int64(60000)).Return(nil)
	reporter, err := NewVisibilityProgressReporter(delivery.ExtendVisibilityTimeout, 60000)
	require.NoError(t, err)
	now := time.Now()
	reporter.(*visibilityProgress).now = func() time.Time { return now }
	results := make([]error, 16)
	var wg sync.WaitGroup
	for i := range results {
		wg.Add(1)
		go func() {
			defer wg.Done()
			results[i] = reporter.Checkpoint(context.Background())
		}()
	}
	wg.Wait()
	for _, err := range results {
		require.NoError(t, err)
	}
}

func TestProgressReporterRejectsCancelledWork(t *testing.T) {
	delivery := queuemock.NewMockDelivery(gomock.NewController(t))
	reporter, err := NewVisibilityProgressReporter(delivery.ExtendVisibilityTimeout, 60000)
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	require.ErrorIs(t, reporter.Checkpoint(ctx), context.Canceled)
	require.ErrorIs(t, reporter.BeforeBlocking(ctx, 120000), context.Canceled)
}

func TestProgressReporterRejectsInvalidBudgets(t *testing.T) {
	delivery := queuemock.NewMockDelivery(gomock.NewController(t))
	for _, timeoutMs := range []int64{0, -1, maxProgressTimeoutMs + 1} {
		_, err := NewVisibilityProgressReporter(delivery.ExtendVisibilityTimeout, timeoutMs)
		require.Error(t, err)
	}
	_, err := NewVisibilityProgressReporter(nil, 60000)
	require.Error(t, err)

	reporter, err := NewVisibilityProgressReporter(delivery.ExtendVisibilityTimeout, 60000)
	require.NoError(t, err)
	for _, timeoutMs := range []int64{0, -1, maxProgressTimeoutMs} {
		require.Error(t, reporter.BeforeBlocking(context.Background(), timeoutMs))
	}
}
