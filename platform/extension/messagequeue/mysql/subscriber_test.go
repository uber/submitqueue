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

package mysql

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/uber-go/tally"
	"go.uber.org/mock/gomock"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest"
	"go.uber.org/zap/zaptest/observer"

	"github.com/uber/submitqueue/platform/base/failure"
	entityqueue "github.com/uber/submitqueue/platform/base/messagequeue"
	extqueue "github.com/uber/submitqueue/platform/extension/messagequeue"
)

// newDeliveryForTest builds a delivery against the standard fixture message,
// so a test only names the parts it cares about.
func newDeliveryForTest(sub *subscriber, attempt int, dlq extqueue.DLQConfig, retry extqueue.RetryConfig) *sqlDelivery {
	msg := entityqueue.NewMessage("msg-1", []byte("payload"), "part-1", nil)
	msg.Tenant = testTenant
	settles := newSettleNotifier()
	settles.delivered()
	return newSQLDelivery(
		msg, "1", attempt, nil,
		sub, testTenant, "test_topic", "part-1", 100, "msg-1", "test-group",
		dlq, retry, failure.Failure{}, false, settles,
	)
}

// wokeWorker reports whether the notifier has a wake-up pending, consuming it.
func wokeWorker(n *settleNotifier) bool {
	select {
	case <-n.wake:
		return true
	default:
		return false
	}
}

func newTestPartitionWorker(s *subscriber, sub *subscription) *partitionWorker {
	return newPartitionWorker(s, sub, entityqueue.PartitionIdentity{Tenant: testTenant, PartitionKey: "part-1"}, func() {})
}

func testSubscriptionConfig() extqueue.SubscriptionConfig {
	return extqueue.DefaultSubscriptionConfig("test-subscriber", "test-consumer")
}

// newTestHeartbeatStore creates a mock heartbeat store that allows all calls
func newTestHeartbeatStore(ctrl *gomock.Controller) *MocksubscriberHeartbeatStore {
	mockHB := NewMocksubscriberHeartbeatStore(ctrl)
	mockHB.EXPECT().HeartbeatForTenants(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	mockHB.EXPECT().ActiveSubscribersForTenants(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(map[string][]string{}, nil).AnyTimes()
	mockHB.EXPECT().DeregisterForTenants(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	mockHB.EXPECT().PurgeStaleForTenants(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	return mockHB
}

func allowSupervisorLeaseCalls(mockLeaseStore *MockpartitionLeaseStore) {
	mockLeaseStore.EXPECT().GetLeasedPartitionsForTenants(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(map[string][]string{}, nil).AnyTimes()
	mockLeaseStore.EXPECT().DiscoverPartitions(gomock.Any(), gomock.Any(), gomock.Any()).Return(map[string][]string{}, nil).AnyTimes()
	mockLeaseStore.EXPECT().GetAllLeasesForTenants(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(map[string][]leaseInfo{}, nil).AnyTimes()
	mockLeaseStore.EXPECT().RenewOwnedLeases(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(int64(0), nil).AnyTimes()
	mockLeaseStore.EXPECT().ReleaseOwnedLeases(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(int64(0), nil).AnyTimes()
	mockLeaseStore.EXPECT().PurgeStaleForTenants(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	mockLeaseStore.EXPECT().TryAcquireLease(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(false, nil).AnyTimes()
}

// newTestDeliveryStateStore creates a mock delivery state store that allows all calls
func newTestDeliveryStateStore(ctrl *gomock.Controller) *MockdeliveryStateStore {
	mockDS := NewMockdeliveryStateStore(ctrl)
	mockDS.EXPECT().MarkDelivered(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(0, nil).AnyTimes()
	mockDS.EXPECT().MarkAcked(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	mockDS.EXPECT().MarkNacked(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	mockDS.EXPECT().GetDeliveryState(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(DeliveryState{}, false, nil).AnyTimes()
	mockDS.EXPECT().AdvanceWatermark(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(int64(0), nil).AnyTimes()
	mockDS.EXPECT().ExtendVisibility(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	return mockDS
}

func setupSubscriberTest(t *testing.T, mockMessageStore *MockmessageStore, mockOffsetStore *MockoffsetStore, mockLeaseStore *MockpartitionLeaseStore) extqueue.Subscriber {
	t.Helper()
	ctrl := gomock.NewController(t)
	mockHeartbeatStore := newTestHeartbeatStore(ctrl)
	mockDeliveryStateStore := newTestDeliveryStateStore(ctrl)
	// Allow watermark advancement calls from poll loop
	mockOffsetStore.EXPECT().GetAckedOffset(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(int64(0), nil).AnyTimes()
	mockMessageStore.EXPECT().GetOffsetsAbove(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(nil, nil).AnyTimes()
	return NewSubscriber(zaptest.NewLogger(t).Sugar().Named("subscriber"), tally.NoopScope.SubScope("subscriber"), mockMessageStore, mockOffsetStore, mockLeaseStore, mockHeartbeatStore, mockDeliveryStateStore, []string{testTenant})
}

func TestSubscriber_Subscribe(t *testing.T) {
	tests := []struct {
		name          string
		topics        []string
		expectSame    bool
		expectedChans int
	}{
		{
			name:          "single topic subscription",
			topics:        []string{"test_topic"},
			expectedChans: 1,
		},
		{
			name:          "multiple different topics",
			topics:        []string{"topic1", "topic2"},
			expectedChans: 2,
		},
		{
			name:          "same topic and consumer group returns same channel",
			topics:        []string{"test_topic", "test_topic"},
			expectSame:    true,
			expectedChans: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			defer ctrl.Finish()

			mockMessageStore := NewMockmessageStore(ctrl)
			mockOffsetStore := NewMockoffsetStore(ctrl)
			mockLeaseStore := NewMockpartitionLeaseStore(ctrl)

			allowSupervisorLeaseCalls(mockLeaseStore)

			sub := setupSubscriberTest(t, mockMessageStore, mockOffsetStore, mockLeaseStore)
			// Close waits for managePartitions to exit; a bare cancel would only
			// signal it. Registered after the ctrl.Finish defer above so LIFO
			// runs it first — gomock fails a mock call made after Finish.
			defer func() {
				require.NoError(t, sub.Close())
			}()

			ctx := context.Background()
			cfg := testSubscriptionConfig()

			var channels []<-chan extqueue.Delivery
			for _, topic := range tt.topics {
				ch, err := sub.Subscribe(ctx, topic, cfg)
				require.NoError(t, err)
				assert.NotNil(t, ch)
				channels = append(channels, ch)
			}

			if tt.expectSame && len(channels) == 2 {
				assert.Equal(t, channels[0], channels[1], "should return same channel for same topic and consumer group")
			}
		})
	}
}

func TestSubscriber_SubscribeRejectsInvalidRetryConfig(t *testing.T) {
	tests := []struct {
		name    string
		retry   extqueue.RetryConfig
		wantErr string
	}{
		{name: "negative max attempts", retry: extqueue.RetryConfig{MaxAttempts: -1}, wantErr: "MaxAttempts"},
		{name: "negative initial backoff", retry: extqueue.RetryConfig{InitialBackoffMs: -1}, wantErr: "InitialBackoffMs"},
		{name: "negative max backoff", retry: extqueue.RetryConfig{MaxBackoffMs: -1}, wantErr: "MaxBackoffMs"},
		{name: "initial backoff above safety ceiling", retry: extqueue.RetryConfig{InitialBackoffMs: maxRetryBackoffMs + 1}, wantErr: "InitialBackoffMs"},
		{name: "max backoff above safety ceiling", retry: extqueue.RetryConfig{MaxBackoffMs: maxRetryBackoffMs + 1}, wantErr: "MaxBackoffMs"},
		{name: "initial backoff above configured maximum", retry: extqueue.RetryConfig{InitialBackoffMs: 2000, MaxBackoffMs: 1000}, wantErr: "must not exceed MaxBackoffMs"},
		{name: "negative multiplier", retry: extqueue.RetryConfig{BackoffMultiplier: -1}, wantErr: "BackoffMultiplier"},
		{name: "NaN multiplier", retry: extqueue.RetryConfig{BackoffMultiplier: math.NaN()}, wantErr: "BackoffMultiplier"},
		{name: "infinite multiplier", retry: extqueue.RetryConfig{BackoffMultiplier: math.Inf(1)}, wantErr: "BackoffMultiplier"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			sub := setupSubscriberTest(t, NewMockmessageStore(ctrl), NewMockoffsetStore(ctrl), NewMockpartitionLeaseStore(ctrl))
			t.Cleanup(func() { require.NoError(t, sub.Close()) })

			ch, err := sub.Subscribe(context.Background(), "test_topic", extqueue.SubscriptionConfig{Retry: tt.retry})
			require.Nil(t, ch)
			require.ErrorIs(t, err, ErrInvalidConfig)
			assert.ErrorContains(t, err, tt.wantErr)
		})
	}
}

func TestSubscriber_SubscribeRejectsInvalidIdentifiers(t *testing.T) {
	overlong := strings.Repeat("x", maxIdentifierLength+1)
	validConfig := testSubscriptionConfig()
	tests := []struct {
		name    string
		topic   string
		config  extqueue.SubscriptionConfig
		tenants []string
	}{
		{name: "no tenants", topic: "test_topic", config: validConfig},
		{name: "overlong topic", topic: overlong, config: validConfig, tenants: []string{testTenant}},
		{name: "overlong consumer group", topic: "test_topic", config: func() extqueue.SubscriptionConfig {
			cfg := validConfig
			cfg.ConsumerGroup = overlong
			return cfg
		}(), tenants: []string{testTenant}},
		{name: "overlong subscriber name", topic: "test_topic", config: func() extqueue.SubscriptionConfig {
			cfg := validConfig
			cfg.SubscriberName = overlong
			return cfg
		}(), tenants: []string{testTenant}},
		{name: "overlong tenant", topic: "test_topic", config: validConfig, tenants: []string{overlong}},
		{name: "non-ASCII tenant", topic: "test_topic", config: validConfig, tenants: []string{"tenant-é"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sub := NewSubscriber(
				zaptest.NewLogger(t).Sugar(),
				tally.NoopScope,
				nil,
				nil,
				nil,
				nil,
				nil,
				tt.tenants,
			)

			ch, err := sub.Subscribe(context.Background(), tt.topic, tt.config)
			require.Nil(t, ch)
			require.ErrorIs(t, err, ErrInvalidConfig)
		})
	}
}

func TestSubscriber_SubscribeContextCancellation(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	mockMessageStore := NewMockmessageStore(ctrl)
	mockOffsetStore := NewMockoffsetStore(ctrl)
	mockLeaseStore := NewMockpartitionLeaseStore(ctrl)
	allowSupervisorLeaseCalls(mockLeaseStore)

	sub := setupSubscriberTest(t, mockMessageStore, mockOffsetStore, mockLeaseStore)
	defer func() {
		require.NoError(t, sub.Close())
	}()

	ctx, cancel := context.WithCancel(context.Background())
	ch, err := sub.Subscribe(ctx, "test_topic", testSubscriptionConfig())
	require.NoError(t, err)

	cancel()

	// Closing deliveryCh is the last step of the shutdown path, so a blocking
	// receive is the synchronization point (test timeout handles a hang).
	_, ok := <-ch
	assert.False(t, ok, "delivery channel should close when the subscribe context is cancelled")
}

func TestSubscriber_SubscribeReplacesStaleSubscription(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	mockMessageStore := NewMockmessageStore(ctrl)
	mockOffsetStore := NewMockoffsetStore(ctrl)
	mockLeaseStore := NewMockpartitionLeaseStore(ctrl)
	allowSupervisorLeaseCalls(mockLeaseStore)

	sub := setupSubscriberTest(t, mockMessageStore, mockOffsetStore, mockLeaseStore)
	defer func() {
		require.NoError(t, sub.Close())
	}()

	cfg := testSubscriptionConfig()

	ctx, cancel := context.WithCancel(context.Background())
	stale, err := sub.Subscribe(ctx, "test_topic", cfg)
	require.NoError(t, err)

	cancel()
	_, ok := <-stale
	require.False(t, ok)

	fresh, err := sub.Subscribe(context.Background(), "test_topic", cfg)
	require.NoError(t, err)
	assert.NotEqual(t, stale, fresh, "a new subscription must not reuse the stale closed channel")

	select {
	case _, ok := <-fresh:
		t.Fatalf("new subscription channel should be open, receive returned ok=%v", ok)
	default:
	}
}

func TestSQLDelivery_Ack(t *testing.T) {
	tests := []struct {
		name         string
		alreadyAcked bool
		markAckedErr error
		expectErr    bool
	}{
		{
			name: "successful ack",
		},
		{
			name:         "already acknowledged returns error",
			alreadyAcked: true,
			expectErr:    true,
		},
		{
			name:         "MarkAcked failure returns error",
			markAckedErr: fmt.Errorf("db error"),
			expectErr:    true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			defer ctrl.Finish()

			mockMsgStore := NewMockmessageStore(ctrl)
			mockOffStore := NewMockoffsetStore(ctrl)
			mockLeaseStore := NewMockpartitionLeaseStore(ctrl)
			mockDeliveryState := NewMockdeliveryStateStore(ctrl)

			sub := NewSubscriber(
				zaptest.NewLogger(t).Sugar(),
				tally.NoopScope,
				mockMsgStore,
				mockOffStore,
				mockLeaseStore,
				newTestHeartbeatStore(ctrl),
				mockDeliveryState,
				[]string{testTenant},
			)

			d := newDeliveryForTest(sub, 1, extqueue.DLQConfig{}, extqueue.RetryConfig{})

			if tt.alreadyAcked {
				d.acknowledged = true
			}

			if !tt.alreadyAcked {
				// Ack only calls MarkAcked — watermark is deferred to poll loop
				mockDeliveryState.EXPECT().MarkAcked(
					gomock.Any(), "test-group", testTenant, "test_topic", "part-1", int64(100),
				).Return(tt.markAckedErr)
			}

			err := d.Ack(context.Background())
			assert.Equal(t, !tt.alreadyAcked, wokeWorker(d.settles), "ending a delivery wakes its worker even when the write fails")

			if tt.expectErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
				assert.True(t, d.acknowledged)
			}
		})
	}
}

func TestSQLDelivery_Postpone(t *testing.T) {
	tests := []struct {
		name             string
		alreadyAcked     bool
		markPostponedErr error
		expectErr        bool
	}{
		{
			name: "successful postpone",
		},
		{
			name:         "already acknowledged returns error",
			alreadyAcked: true,
			expectErr:    true,
		},
		{
			name:             "MarkPostponed failure returns error",
			markPostponedErr: fmt.Errorf("db error"),
			expectErr:        true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			defer ctrl.Finish()

			mockMsgStore := NewMockmessageStore(ctrl)
			mockOffStore := NewMockoffsetStore(ctrl)
			mockLeaseStore := NewMockpartitionLeaseStore(ctrl)
			mockDeliveryState := NewMockdeliveryStateStore(ctrl)

			sub := NewSubscriber(
				zaptest.NewLogger(t).Sugar(),
				tally.NoopScope,
				mockMsgStore,
				mockOffStore,
				mockLeaseStore,
				newTestHeartbeatStore(ctrl),
				mockDeliveryState,
				[]string{testTenant},
			)

			d := newDeliveryForTest(sub, 1, extqueue.DLQConfig{}, extqueue.RetryConfig{})

			if tt.alreadyAcked {
				d.acknowledged = true
			}

			if !tt.alreadyAcked {
				mockDeliveryState.EXPECT().MarkPostponed(
					gomock.Any(), "test-group", testTenant, "test_topic", "part-1", int64(100), int64(5000),
				).Return(tt.markPostponedErr)
			}

			err := d.Postpone(context.Background(), 5000)
			assert.Equal(t, !tt.alreadyAcked, wokeWorker(d.settles), "ending a delivery wakes its worker even when the write fails")

			if tt.expectErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
				assert.True(t, d.acknowledged)
			}
		})
	}
}

func TestSQLDelivery_Reject(t *testing.T) {
	tests := []struct {
		name          string
		dlqEnabled    bool
		alreadyAcked  bool
		moveToDLQErr  error
		expectErr     bool
		expectMoveDLQ bool
		expectAck     bool
	}{
		{
			name:          "DLQ enabled moves message to DLQ",
			dlqEnabled:    true,
			expectMoveDLQ: true,
		},
		{
			name:      "DLQ disabled marks as acked",
			expectAck: true,
		},
		{
			name:         "already acknowledged returns error",
			dlqEnabled:   true,
			alreadyAcked: true,
			expectErr:    true,
		},
		{
			name:          "DLQ enabled but MoveToDLQ fails",
			dlqEnabled:    true,
			moveToDLQErr:  fmt.Errorf("db error"),
			expectErr:     true,
			expectMoveDLQ: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			defer ctrl.Finish()

			mockMsgStore := NewMockmessageStore(ctrl)
			mockOffStore := NewMockoffsetStore(ctrl)
			mockLeaseStore := NewMockpartitionLeaseStore(ctrl)
			mockDeliveryState := NewMockdeliveryStateStore(ctrl)

			sub := NewSubscriber(
				zaptest.NewLogger(t).Sugar(),
				tally.NoopScope,
				mockMsgStore,
				mockOffStore,
				mockLeaseStore,
				newTestHeartbeatStore(ctrl),
				mockDeliveryState,
				[]string{testTenant},
			)

			dlqConfig := extqueue.DLQConfig{
				Enabled:     tt.dlqEnabled,
				TopicSuffix: "_dlq",
			}

			d := newDeliveryForTest(sub, 1, dlqConfig, extqueue.RetryConfig{})

			if tt.alreadyAcked {
				d.acknowledged = true
			}

			if tt.expectMoveDLQ {
				mockMsgStore.EXPECT().MoveToDLQ(
					gomock.Any(), testTenant, "test_topic", "part-1", "msg-1", 1, failure.New("bad payload"), "_dlq",
				).Return(tt.moveToDLQErr)

				if tt.moveToDLQErr == nil {
					mockDeliveryState.EXPECT().MarkAcked(
						gomock.Any(), "test-group", testTenant, "test_topic", "part-1", int64(100),
					).Return(nil)
				}
			}

			if tt.expectAck {
				mockDeliveryState.EXPECT().MarkAcked(
					gomock.Any(), "test-group", testTenant, "test_topic", "part-1", int64(100),
				).Return(nil)
			}

			err := d.Reject(context.Background(), failure.New("bad payload"))
			assert.Equal(t, !tt.alreadyAcked, wokeWorker(d.settles), "ending a delivery wakes its worker even when the write fails")

			if tt.expectErr {
				require.Error(t, err)
				return
			}

			require.NoError(t, err)
			assert.True(t, d.acknowledged)
		})
	}
}

// A nack that spends the last of the retry budget dead-letters here, with the
// reason it was given. Left to the poll loop, the message would be
// dead-lettered on the next round with a generic reason and this one lost.
//
// The boundary matters as much as the behaviour: dead-lettering one attempt too
// early would silently cost every message a retry.
func TestSQLDelivery_NackDeadLettersWhenBudgetSpent(t *testing.T) {
	tests := []struct {
		name             string
		attempt          int
		retry            extqueue.RetryConfig
		wantDLQ          bool
		wantRetryDelayMs int64
	}{
		{
			name: "first retry uses initial delay", attempt: 1,
			retry:            extqueue.RetryConfig{MaxAttempts: 3, InitialBackoffMs: 1000, MaxBackoffMs: 30000, BackoffMultiplier: 2},
			wantRetryDelayMs: 1000,
		},
		{
			name: "second retry multiplies delay", attempt: 2,
			retry:            extqueue.RetryConfig{MaxAttempts: 3, InitialBackoffMs: 1000, MaxBackoffMs: 30000, BackoffMultiplier: 2},
			wantRetryDelayMs: 2000,
		},
		{
			name: "delay is capped", attempt: 6,
			retry:            extqueue.RetryConfig{MaxAttempts: 10, InitialBackoffMs: 1000, MaxBackoffMs: 30000, BackoffMultiplier: 2},
			wantRetryDelayMs: 30000,
		},
		{
			name: "initial delay is capped", attempt: 1,
			retry:            extqueue.RetryConfig{MaxAttempts: 3, InitialBackoffMs: 5000, MaxBackoffMs: 2000, BackoffMultiplier: 2},
			wantRetryDelayMs: 2000,
		},
		{
			name: "unset multiplier uses constant delay", attempt: 2,
			retry:            extqueue.RetryConfig{MaxAttempts: 3, InitialBackoffMs: 1000, MaxBackoffMs: 30000},
			wantRetryDelayMs: 1000,
		},
		{
			name: "fractional multiplier compounds from initial delay", attempt: 3,
			retry:            extqueue.RetryConfig{MaxAttempts: 4, InitialBackoffMs: 1, BackoffMultiplier: 1.5},
			wantRetryDelayMs: 2,
		},
		{
			name: "uncapped backoff uses safety ceiling", attempt: 3,
			retry:            extqueue.RetryConfig{MaxAttempts: 4, InitialBackoffMs: 1000, BackoffMultiplier: 10},
			wantRetryDelayMs: maxRetryBackoffMs,
		},
		{
			name: "configured cap cannot exceed safety ceiling", attempt: 3,
			retry:            extqueue.RetryConfig{MaxAttempts: 4, InitialBackoffMs: 1000, MaxBackoffMs: 120000, BackoffMultiplier: 10},
			wantRetryDelayMs: maxRetryBackoffMs,
		},
		{
			name: "unset initial delay retries immediately", attempt: 1,
			retry: extqueue.RetryConfig{MaxAttempts: 3},
		},
		{
			name: "final attempt dead-letters", attempt: 3,
			retry:   extqueue.RetryConfig{MaxAttempts: 3, InitialBackoffMs: 1000, MaxBackoffMs: 30000, BackoffMultiplier: 2},
			wantDLQ: true,
		},
		{
			name: "single-attempt budget dead-letters at once", attempt: 1,
			retry:   extqueue.RetryConfig{MaxAttempts: 1},
			wantDLQ: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			defer ctrl.Finish()

			mockMsgStore := NewMockmessageStore(ctrl)
			mockDeliveryState := NewMockdeliveryStateStore(ctrl)

			sub := NewSubscriber(
				zaptest.NewLogger(t).Sugar(),
				tally.NoopScope,
				mockMsgStore,
				NewMockoffsetStore(ctrl),
				NewMockpartitionLeaseStore(ctrl),
				newTestHeartbeatStore(ctrl),
				mockDeliveryState,
				[]string{testTenant},
			)

			dlqConfig := extqueue.DLQConfig{Enabled: true, TopicSuffix: "_dlq"}
			d := newDeliveryForTest(sub, tt.attempt, dlqConfig, tt.retry)

			f := failure.New("boom", failure.Subject{Type: "batch", ID: "1"})

			if tt.wantDLQ {
				mockMsgStore.EXPECT().MoveToDLQ(
					gomock.Any(), testTenant, "test_topic", "part-1", "msg-1", tt.attempt, f, "_dlq",
				).Return(nil)
				mockDeliveryState.EXPECT().MarkAcked(
					gomock.Any(), "test-group", testTenant, "test_topic", "part-1", int64(100),
				).Return(nil)
			} else {
				mockDeliveryState.EXPECT().MarkNacked(
					gomock.Any(), "test-group", testTenant, "test_topic", "part-1", int64(100), tt.wantRetryDelayMs,
				).Return(nil)
			}

			require.NoError(t, d.Nack(context.Background(), f))
			assert.True(t, d.acknowledged)
			assert.True(t, wokeWorker(d.settles))
		})
	}
}

func TestPartitionWorker_PollRetryLimit(t *testing.T) {
	tests := []struct {
		name            string
		maxAttempts     int
		retryCount      int
		expectAck       bool
		expectDelivery  bool
		expectedAttempt int
	}{
		{
			name:        "finite subscription acknowledges after visibility expiry exhausts retries",
			maxAttempts: 3,
			retryCount:  3,
			expectAck:   true,
		},
		{
			name:            "unlimited subscription redelivers after visibility expiry",
			maxAttempts:     0,
			retryCount:      1001,
			expectDelivery:  true,
			expectedAttempt: 1002,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			mockMessageStore := NewMockmessageStore(ctrl)
			mockOffsetStore := NewMockoffsetStore(ctrl)
			mockDeliveryState := NewMockdeliveryStateStore(ctrl)

			s := NewSubscriber(
				zaptest.NewLogger(t).Sugar(),
				tally.NoopScope,
				mockMessageStore,
				mockOffsetStore,
				NewMockpartitionLeaseStore(ctrl),
				newTestHeartbeatStore(ctrl),
				mockDeliveryState,
				[]string{testTenant},
			)

			cfg := testSubscriptionConfig()
			cfg.Retry.MaxAttempts = tt.maxAttempts
			cfg.DLQ.Enabled = false
			deliveryCh := make(chan extqueue.Delivery, 1)
			sub := &subscription{
				topic:      "test_topic",
				config:     cfg,
				deliveryCh: deliveryCh,
				workers:    make(map[entityqueue.PartitionIdentity]*partitionWorker),
			}
			worker := newTestPartitionWorker(s, sub)
			row := messageRow{
				ID:           "msg-1",
				Offset:       1,
				Tenant:       testTenant,
				PartitionKey: "part-1",
				Payload:      []byte("payload"),
				PublishedAt:  time.Now().UnixMilli(),
			}

			mockOffsetStore.EXPECT().Initialize(gomock.Any(), testTenant, "test_topic", "part-1", cfg.ConsumerGroup).Return(nil)
			mockOffsetStore.EXPECT().GetAckedOffset(gomock.Any(), testTenant, "test_topic", "part-1", cfg.ConsumerGroup).Return(int64(0), nil)
			mockMessageStore.EXPECT().FetchByOffset(gomock.Any(), testTenant, "test_topic", "part-1", int64(0), cfg.BatchSize).Return([]messageRow{row}, nil)
			mockDeliveryState.EXPECT().GetDeliveryState(gomock.Any(), cfg.ConsumerGroup, testTenant, "test_topic", "part-1", int64(1)).
				Return(DeliveryState{InvisibleUntil: time.Now().Add(-time.Second).UnixMilli(), RetryCount: tt.retryCount}, true, nil)
			mockDeliveryState.EXPECT().MarkDelivered(gomock.Any(), cfg.ConsumerGroup, testTenant, "test_topic", "part-1", int64(1), cfg.VisibilityTimeoutMs).
				Return(tt.retryCount, nil)
			if tt.expectAck {
				mockDeliveryState.EXPECT().MarkAcked(gomock.Any(), cfg.ConsumerGroup, testTenant, "test_topic", "part-1", int64(1)).Return(nil)
			}
			mockMessageStore.EXPECT().GetOffsetsAbove(gomock.Any(), testTenant, "test_topic", "part-1", int64(0), watermarkAdvancementLimit).Return([]int64{1}, nil)
			mockDeliveryState.EXPECT().AdvanceWatermark(gomock.Any(), cfg.ConsumerGroup, testTenant, "test_topic", "part-1", int64(0), []int64{1}).Return(int64(0), nil)

			_, err := worker.pollAndDeliver(context.Background())
			require.NoError(t, err)

			select {
			case delivery := <-deliveryCh:
				require.True(t, tt.expectDelivery)
				assert.Equal(t, tt.expectedAttempt, delivery.Attempt())
			default:
				assert.False(t, tt.expectDelivery)
			}
		})
	}
}

// A message arriving from its original topic has no failure to report, which is
// how a DLQ consumer tells "nothing recorded" apart from a recorded failure
// that named nothing.
func TestSQLDelivery_FailureAbsentOnNormalDelivery(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	sub := NewSubscriber(
		zaptest.NewLogger(t).Sugar(),
		tally.NoopScope,
		NewMockmessageStore(ctrl),
		NewMockoffsetStore(ctrl),
		NewMockpartitionLeaseStore(ctrl),
		newTestHeartbeatStore(ctrl),
		NewMockdeliveryStateStore(ctrl),
		[]string{testTenant},
	)

	d := newDeliveryForTest(sub, 1, extqueue.DLQConfig{}, extqueue.RetryConfig{})

	got, failed := d.Failure()
	assert.False(t, failed)
	assert.Equal(t, failure.Failure{}, got)
}

// TestSubscriber_Close tests subscriber close behavior
func TestSubscriber_Close(t *testing.T) {
	tests := []struct {
		name           string
		setupSub       func(ctx context.Context, sub extqueue.Subscriber) error
		closeCount     int
		subscribeAfter bool
		expectSubError bool
	}{
		{
			name: "close with active subscription",
			setupSub: func(ctx context.Context, sub extqueue.Subscriber) error {
				_, err := sub.Subscribe(ctx, "test_topic", testSubscriptionConfig())
				return err
			},
			closeCount: 1,
		},
		{
			name:       "close is idempotent",
			setupSub:   func(ctx context.Context, sub extqueue.Subscriber) error { return nil },
			closeCount: 2,
		},
		{
			name:           "subscribe after close fails",
			setupSub:       func(ctx context.Context, sub extqueue.Subscriber) error { return nil },
			closeCount:     1,
			subscribeAfter: true,
			expectSubError: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			defer ctrl.Finish()

			mockMessageStore := NewMockmessageStore(ctrl)
			mockOffsetStore := NewMockoffsetStore(ctrl)
			mockLeaseStore := NewMockpartitionLeaseStore(ctrl)

			// Expect lease operations during cleanup
			allowSupervisorLeaseCalls(mockLeaseStore)

			sub := setupSubscriberTest(t, mockMessageStore, mockOffsetStore, mockLeaseStore)
			ctx := context.Background()

			// Setup subscription if needed
			if tt.setupSub != nil {
				err := tt.setupSub(ctx, sub)
				require.NoError(t, err)
			}

			// Close multiple times if needed
			for i := 0; i < tt.closeCount; i++ {
				err := sub.Close()
				require.NoError(t, err)
			}

			// Try to subscribe after close if needed
			if tt.subscribeAfter {
				ch, err := sub.Subscribe(ctx, "test_topic", testSubscriptionConfig())
				if tt.expectSubError {
					require.Error(t, err)
					require.True(t, errors.Is(err, ErrSubscriberClosed))
					assert.Nil(t, ch)
				} else {
					require.NoError(t, err)
					assert.NotNil(t, ch)
				}
			}
		})
	}
}

func TestSubscriber_CloseReturnsErrorOnSupervisorTimeout(t *testing.T) {
	ctrl := gomock.NewController(t)
	subscriberImpl := setupSubscriberTest(
		t,
		NewMockmessageStore(ctrl),
		NewMockoffsetStore(ctrl),
		NewMockpartitionLeaseStore(ctrl),
	)
	sub := subscriberImpl.(*subscriber)
	sub.shutdownTimeout = 0
	sub.subscriptions["test-topic:test-consumer"] = &subscription{
		topic:      "test-topic",
		config:     testSubscriptionConfig(),
		cancelFunc: func() {},
		done:       make(chan struct{}),
	}

	require.Error(t, sub.Close())
	assert.True(t, sub.closed)

	deliveries, err := sub.Subscribe(context.Background(), "another-topic", testSubscriptionConfig())
	require.ErrorIs(t, err, ErrSubscriberClosed)
	assert.Nil(t, deliveries)
}

func TestSubscriber_SubscribeDuringCloseDoesNotWaitForSupervisor(t *testing.T) {
	ctrl := gomock.NewController(t)
	subscriberImpl := setupSubscriberTest(
		t,
		NewMockmessageStore(ctrl),
		NewMockoffsetStore(ctrl),
		NewMockpartitionLeaseStore(ctrl),
	)
	sub := subscriberImpl.(*subscriber)
	sub.shutdownTimeout = time.Hour
	hung := make(chan struct{})
	sub.subscriptions["test-topic:test-consumer"] = &subscription{
		topic:      "test-topic",
		config:     testSubscriptionConfig(),
		cancelFunc: func() {},
		done:       hung,
	}

	closeErr := make(chan error, 1)
	go func() {
		closeErr <- sub.Close()
	}()

	for {
		sub.mu.RLock()
		closed := sub.closed
		sub.mu.RUnlock()
		if closed {
			break
		}
	}

	deliveries, err := sub.Subscribe(context.Background(), "another-topic", testSubscriptionConfig())
	require.ErrorIs(t, err, ErrSubscriberClosed)
	assert.Nil(t, deliveries)

	close(hung)
	require.NoError(t, <-closeErr)
}

// TestSubscriber_ReconcilePartitionWorkers tests that workers are started/stopped
// based on lease changes.
func TestSubscriber_ReconcilePartitionWorkers(t *testing.T) {
	tests := []struct {
		name          string
		initialLeases []string
		updatedLeases []string
	}{
		{
			name:          "start workers for new leases",
			initialLeases: []string{},
			updatedLeases: []string{"part-1", "part-2"},
		},
		{
			name:          "stop workers for lost leases",
			initialLeases: []string{"part-1", "part-2"},
			updatedLeases: []string{"part-1"},
		},
		{
			name:          "no changes when leases unchanged",
			initialLeases: []string{"part-1"},
			updatedLeases: []string{"part-1"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)

			mockMessageStore := NewMockmessageStore(ctrl)
			mockOffsetStore := NewMockoffsetStore(ctrl)
			mockLeaseStore := NewMockpartitionLeaseStore(ctrl)

			s := NewSubscriber(
				zaptest.NewLogger(t).Sugar(),
				tally.NoopScope,
				mockMessageStore,
				mockOffsetStore,
				mockLeaseStore,
				newTestHeartbeatStore(ctrl),
				newTestDeliveryStateStore(ctrl),
				[]string{testTenant},
			)

			// Allow offset initialization, fetch, and watermark calls from workers
			mockOffsetStore.EXPECT().Initialize(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
			mockOffsetStore.EXPECT().GetAckedOffset(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(int64(0), nil).AnyTimes()
			mockMessageStore.EXPECT().FetchByOffset(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(nil, nil).AnyTimes()
			mockMessageStore.EXPECT().GetOffsetsAbove(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(nil, nil).AnyTimes()
			mockMessageStore.EXPECT().GarbageCollect(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(int64(0), nil).AnyTimes()
			mockOffsetStore.EXPECT().GetMinAckedOffset(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(int64(0), false, nil).AnyTimes()

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			sub := &subscription{
				topic:      "test_topic",
				config:     testSubscriptionConfig(),
				deliveryCh: make(chan extqueue.Delivery, 100),
				workers:    make(map[entityqueue.PartitionIdentity]*partitionWorker),
			}

			// Start initial workers
			s.reconcilePartitionWorkers(ctx, sub, tenantPartitionKeys(testTenant, tt.initialLeases))

			sub.workersMu.Lock()
			assert.Equal(t, len(tt.initialLeases), len(sub.workers))
			sub.workersMu.Unlock()

			// Reconcile with updated leases
			s.reconcilePartitionWorkers(ctx, sub, tenantPartitionKeys(testTenant, tt.updatedLeases))

			sub.workersMu.Lock()
			assert.Equal(t, len(tt.updatedLeases), len(sub.workers))
			for _, pk := range tt.updatedLeases {
				assert.Contains(t, sub.workers, entityqueue.PartitionIdentity{Tenant: testTenant, PartitionKey: pk})
			}
			sub.workersMu.Unlock()

			// Cleanup: stop all workers
			cancel()
			s.stopAllWorkers(sub)
		})
	}
}

func TestSubscriber_ReconcilePartitionWorkersKeepsTenantIdentity(t *testing.T) {
	ctrl := gomock.NewController(t)
	mockMessageStore := NewMockmessageStore(ctrl)
	mockOffsetStore := NewMockoffsetStore(ctrl)
	s := NewSubscriber(
		zaptest.NewLogger(t).Sugar(),
		tally.NoopScope,
		mockMessageStore,
		mockOffsetStore,
		NewMockpartitionLeaseStore(ctrl),
		newTestHeartbeatStore(ctrl),
		newTestDeliveryStateStore(ctrl),
		[]string{"tenant-a", "tenant-b"},
	)

	mockOffsetStore.EXPECT().Initialize(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	mockOffsetStore.EXPECT().GetAckedOffset(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(int64(0), nil).AnyTimes()
	mockOffsetStore.EXPECT().GetMinAckedOffset(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(int64(0), false, nil).AnyTimes()
	mockMessageStore.EXPECT().FetchByOffset(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(nil, nil).AnyTimes()
	mockMessageStore.EXPECT().GetOffsetsAbove(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(nil, nil).AnyTimes()

	ctx, cancel := context.WithCancel(context.Background())
	sub := &subscription{
		topic:      "test-topic",
		config:     testSubscriptionConfig(),
		deliveryCh: make(chan extqueue.Delivery, 2),
		workers:    make(map[entityqueue.PartitionIdentity]*partitionWorker),
	}
	partitions := []entityqueue.PartitionIdentity{
		{Tenant: "tenant-a", PartitionKey: "shared"},
		{Tenant: "tenant-b", PartitionKey: "shared"},
	}

	s.reconcilePartitionWorkers(ctx, sub, partitions)
	require.Len(t, sub.workers, 2)
	for _, partition := range partitions {
		worker, ok := sub.workers[partition]
		require.True(t, ok)
		assert.Equal(t, partition.Tenant, worker.tenant)
		assert.Equal(t, partition.PartitionKey, worker.partitionKey)
	}

	cancel()
	s.stopAllWorkers(sub)
}

func TestSubscriber_DiscoverFailureKeepsCachedDiscovery(t *testing.T) {
	const tenantFailed = "tenant-failed"
	ctrl := gomock.NewController(t)
	mockLeaseStore := NewMockpartitionLeaseStore(ctrl)
	discoveryErr := errors.New("tenant store unavailable")

	cfg := testSubscriptionConfig()
	cfg.PollIntervalMs = int64(time.Hour / time.Millisecond)

	mockLeaseStore.EXPECT().
		DiscoverPartitions(gomock.Any(), []string{tenantFailed}, "test-topic").
		Return(nil, discoveryErr)

	s := NewSubscriber(
		zaptest.NewLogger(t).Sugar(),
		tally.NoopScope,
		NewMockmessageStore(ctrl),
		NewMockoffsetStore(ctrl),
		mockLeaseStore,
		newTestHeartbeatStore(ctrl),
		newTestDeliveryStateStore(ctrl),
		[]string{tenantFailed},
	)

	failedWorkerDone := make(chan struct{})
	close(failedWorkerDone)
	failedWorkerKey := entityqueue.PartitionIdentity{Tenant: tenantFailed, PartitionKey: "failed-existing"}
	cached := []entityqueue.PartitionIdentity{{Tenant: tenantFailed, PartitionKey: "failed-discovered"}}
	sub := &subscription{
		topic:      "test-topic",
		config:     cfg,
		deliveryCh: make(chan extqueue.Delivery, 3),
		workers: map[entityqueue.PartitionIdentity]*partitionWorker{
			failedWorkerKey: {
				cancelFunc: func() {},
				done:       failedWorkerDone,
			},
		},
		lastDiscoveredPartitions: cached,
		drainedSince:             map[entityqueue.PartitionIdentity]time.Time{failedWorkerKey: time.Now().Add(-time.Hour)},
	}

	err := s.discoverAndReconcileWorkers(context.Background(), sub, true)
	require.ErrorIs(t, err, discoveryErr)
	assert.NotContains(t, sub.workers, failedWorkerKey)
	assert.Equal(t, cached, sub.lastDiscoveredPartitions)
}

func TestSubscriber_DiscoverFailureStopsUnconfirmedWorkers(t *testing.T) {
	const tenant = "tenant-failed"
	ctrl := gomock.NewController(t)
	mockLeaseStore := NewMockpartitionLeaseStore(ctrl)
	cfg := testSubscriptionConfig()
	cfg.PollIntervalMs = int64(time.Hour / time.Millisecond)
	discoveryErr := errors.New("tenant store unavailable")

	mockLeaseStore.EXPECT().
		DiscoverPartitions(gomock.Any(), []string{tenant}, "test-topic").
		Return(nil, discoveryErr)

	s := NewSubscriber(
		zaptest.NewLogger(t).Sugar(),
		tally.NoopScope,
		NewMockmessageStore(ctrl),
		NewMockoffsetStore(ctrl),
		mockLeaseStore,
		newTestHeartbeatStore(ctrl),
		newTestDeliveryStateStore(ctrl),
		[]string{tenant},
	)

	failedWorkerDone := make(chan struct{})
	close(failedWorkerDone)
	failedWorkerKey := entityqueue.PartitionIdentity{Tenant: tenant, PartitionKey: "p1"}
	sub := &subscription{
		topic:      "test-topic",
		config:     cfg,
		deliveryCh: make(chan extqueue.Delivery, 1),
		workers: map[entityqueue.PartitionIdentity]*partitionWorker{
			failedWorkerKey: {
				cancelFunc: func() {},
				done:       failedWorkerDone,
			},
		},
	}

	err := s.discoverAndReconcileWorkers(context.Background(), sub, true)
	require.ErrorIs(t, err, discoveryErr)
	assert.NotContains(t, sub.workers, failedWorkerKey)
}

func TestSubscriber_GetLeasedPartitionsFailureKeepsCachedDiscovery(t *testing.T) {
	ctrl := gomock.NewController(t)
	mockLeaseStore := NewMockpartitionLeaseStore(ctrl)
	cfg := testSubscriptionConfig()
	cfg.PollIntervalMs = int64(time.Hour / time.Millisecond)
	leasedErr := errors.New("leased partitions unavailable")
	cached := []entityqueue.PartitionIdentity{{Tenant: testTenant, PartitionKey: "cached"}}
	failedWorkerKey := entityqueue.PartitionIdentity{Tenant: testTenant, PartitionKey: "existing"}

	mockLeaseStore.EXPECT().
		DiscoverPartitions(gomock.Any(), []string{testTenant}, "test-topic").
		Return(map[string][]string{testTenant: {"discovered"}}, nil)
	mockLeaseStore.EXPECT().
		GetLeasedPartitionsForTenants(gomock.Any(), []string{testTenant}, "test-topic", cfg.SubscriberName, cfg.ConsumerGroup).
		Return(nil, leasedErr)

	s := NewSubscriber(
		zaptest.NewLogger(t).Sugar(),
		tally.NoopScope,
		NewMockmessageStore(ctrl),
		NewMockoffsetStore(ctrl),
		mockLeaseStore,
		newTestHeartbeatStore(ctrl),
		newTestDeliveryStateStore(ctrl),
		[]string{testTenant},
	)
	failedWorkerDone := make(chan struct{})
	close(failedWorkerDone)
	sub := &subscription{
		topic:      "test-topic",
		config:     cfg,
		deliveryCh: make(chan extqueue.Delivery, 1),
		workers: map[entityqueue.PartitionIdentity]*partitionWorker{
			failedWorkerKey: {
				cancelFunc: func() {},
				done:       failedWorkerDone,
			},
		},
		lastDiscoveredPartitions: cached,
	}

	err := s.discoverAndReconcileWorkers(context.Background(), sub, true)
	require.ErrorIs(t, err, leasedErr)
	assert.NotContains(t, sub.workers, failedWorkerKey)
	assert.Equal(t, cached, sub.lastDiscoveredPartitions)
}

func TestSubscriber_AcquireUnownedPartitions(t *testing.T) {
	cfg := testSubscriptionConfig()
	freshMs := time.Now().UnixMilli()
	staleMs := freshMs - cfg.LeaseDurationMs - 60_000

	expectAcquire := func(mockLeaseStore *MockpartitionLeaseStore, pk string, acquired bool) {
		mockLeaseStore.EXPECT().
			TryAcquireLease(gomock.Any(), testTenant, "test-topic", pk, cfg.SubscriberName, cfg.ConsumerGroup, cfg.LeaseDurationMs).
			Return(acquired, nil)
	}

	tests := []struct {
		name          string
		discovered    []string
		leases        []leaseInfo
		maxPartitions int
		setup         func(*MockpartitionLeaseStore)
		want          []string
	}{
		{
			name:       "acquires unleased, skips fresh lease held by other",
			discovered: []string{"part1", "part2"},
			leases: []leaseInfo{
				{PartitionKey: "part2", LeasedBy: "other-worker", LeaseRenewedAt: freshMs},
			},
			setup: func(mockLeaseStore *MockpartitionLeaseStore) {
				expectAcquire(mockLeaseStore, "part1", true)
			},
			want: []string{"part1"},
		},
		{
			name:       "stale lease held by other is stealable",
			discovered: []string{"part1"},
			leases: []leaseInfo{
				{PartitionKey: "part1", LeasedBy: "other-worker", LeaseRenewedAt: staleMs},
			},
			setup: func(mockLeaseStore *MockpartitionLeaseStore) {
				expectAcquire(mockLeaseStore, "part1", true)
			},
			want: []string{"part1"},
		},
		{
			name:       "self-owned partitions are not re-probed",
			discovered: []string{"part1", "part2"},
			leases: []leaseInfo{
				{PartitionKey: "part1", LeasedBy: cfg.SubscriberName, LeaseRenewedAt: freshMs},
			},
			setup: func(mockLeaseStore *MockpartitionLeaseStore) {
				expectAcquire(mockLeaseStore, "part2", true)
			},
			want: []string{"part2"},
		},
		{
			name:          "stops acquiring when cap reached",
			discovered:    []string{"part1", "part2", "part3"},
			maxPartitions: 2,
			setup: func(mockLeaseStore *MockpartitionLeaseStore) {
				expectAcquire(mockLeaseStore, "part1", true)
				expectAcquire(mockLeaseStore, "part2", true)
			},
			want: []string{"part1", "part2"},
		},
		{
			name:          "pre-owned partitions count toward cap",
			discovered:    []string{"part1", "part2", "part3"},
			maxPartitions: 3,
			leases: []leaseInfo{
				{PartitionKey: "existing1", LeasedBy: cfg.SubscriberName, LeaseRenewedAt: freshMs},
				{PartitionKey: "existing2", LeasedBy: cfg.SubscriberName, LeaseRenewedAt: freshMs},
			},
			setup: func(mockLeaseStore *MockpartitionLeaseStore) {
				expectAcquire(mockLeaseStore, "part1", true)
			},
			want: []string{"part1"},
		},
		{
			name:          "already at cap acquires nothing",
			discovered:    []string{"part1", "part2"},
			maxPartitions: 2,
			leases: []leaseInfo{
				{PartitionKey: "existing1", LeasedBy: cfg.SubscriberName, LeaseRenewedAt: freshMs},
				{PartitionKey: "existing2", LeasedBy: cfg.SubscriberName, LeaseRenewedAt: freshMs},
			},
			want: nil,
		},
		{
			name:       "lost race counts nothing",
			discovered: []string{"part1"},
			setup: func(mockLeaseStore *MockpartitionLeaseStore) {
				expectAcquire(mockLeaseStore, "part1", false)
			},
			want: nil,
		},
		{
			name:       "stale lease held by other is stolen",
			discovered: []string{"part1"},
			leases: []leaseInfo{
				{PartitionKey: "part1", LeasedBy: "other-worker", LeaseRenewedAt: staleMs},
			},
			setup: func(mockLeaseStore *MockpartitionLeaseStore) {
				expectAcquire(mockLeaseStore, "part1", true)
			},
			want: []string{"part1"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			mockLeaseStore := NewMockpartitionLeaseStore(ctrl)
			if tt.setup != nil {
				tt.setup(mockLeaseStore)
			}
			s := NewSubscriber(
				zaptest.NewLogger(t).Sugar(),
				tally.NoopScope,
				NewMockmessageStore(ctrl),
				NewMockoffsetStore(ctrl),
				mockLeaseStore,
				NewMocksubscriberHeartbeatStore(ctrl),
				NewMockdeliveryStateStore(ctrl),
				[]string{testTenant},
			)
			sub := &subscription{topic: "test-topic", config: cfg}
			got := s.acquireUnownedPartitions(context.Background(), sub, testTenant, tt.discovered, tt.leases, tt.maxPartitions)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestSubscriber_LeaseTickRenewsWhenActiveSubscribersFails(t *testing.T) {
	ctrl := gomock.NewController(t)
	mockLeaseStore := NewMockpartitionLeaseStore(ctrl)
	mockHeartbeatStore := NewMocksubscriberHeartbeatStore(ctrl)
	cfg := testSubscriptionConfig()
	activeErr := errors.New("active subscribers unavailable")

	mockLeaseStore.EXPECT().
		GetLeasedPartitionsForTenants(gomock.Any(), []string{testTenant}, "test-topic", cfg.SubscriberName, cfg.ConsumerGroup).
		Return(map[string][]string{testTenant: {"part-1"}}, nil)
	mockHeartbeatStore.EXPECT().
		ActiveSubscribersForTenants(gomock.Any(), []string{testTenant}, "test-topic", cfg.ConsumerGroup, cfg.LeaseDurationMs).
		Return(nil, activeErr)
	mockLeaseStore.EXPECT().
		RenewOwnedLeases(gomock.Any(), []string{testTenant}, "test-topic", cfg.SubscriberName, cfg.ConsumerGroup).
		Return(int64(0), nil)
	mockHeartbeatStore.EXPECT().
		HeartbeatForTenants(gomock.Any(), []string{testTenant}, "test-topic", cfg.SubscriberName, cfg.ConsumerGroup).
		Return(nil)
	mockHeartbeatStore.EXPECT().
		PurgeStaleForTenants(gomock.Any(), []string{testTenant}, "test-topic", cfg.ConsumerGroup, heartbeatPurgeAfterLeaseDurations*cfg.LeaseDurationMs).
		Return(nil)
	mockLeaseStore.EXPECT().
		PurgeStaleForTenants(gomock.Any(), []string{testTenant}, "test-topic", cfg.ConsumerGroup, leasePurgeAfterLeaseDurations*cfg.LeaseDurationMs).
		Return(nil)

	s := NewSubscriber(
		zaptest.NewLogger(t).Sugar(),
		tally.NoopScope,
		NewMockmessageStore(ctrl),
		NewMockoffsetStore(ctrl),
		mockLeaseStore,
		mockHeartbeatStore,
		newTestDeliveryStateStore(ctrl),
		[]string{testTenant},
	)
	sub := &subscription{
		topic:      "test-topic",
		config:     cfg,
		deliveryCh: make(chan extqueue.Delivery, 1),
		workers:    make(map[entityqueue.PartitionIdentity]*partitionWorker),
	}

	s.runLeaseTick(context.Background(), sub, time.Second, []any{"topic", sub.topic})
}

func TestSubscriber_LeaseTickRenewsWhenGetLeasedPartitionsFails(t *testing.T) {
	ctrl := gomock.NewController(t)
	mockLeaseStore := NewMockpartitionLeaseStore(ctrl)
	mockHeartbeatStore := NewMocksubscriberHeartbeatStore(ctrl)
	cfg := testSubscriptionConfig()
	leasedErr := errors.New("leased partitions unavailable")

	mockLeaseStore.EXPECT().
		GetLeasedPartitionsForTenants(gomock.Any(), []string{testTenant}, "test-topic", cfg.SubscriberName, cfg.ConsumerGroup).
		Return(nil, leasedErr)
	mockLeaseStore.EXPECT().
		RenewOwnedLeases(gomock.Any(), []string{testTenant}, "test-topic", cfg.SubscriberName, cfg.ConsumerGroup).
		Return(int64(0), nil)
	mockHeartbeatStore.EXPECT().
		HeartbeatForTenants(gomock.Any(), []string{testTenant}, "test-topic", cfg.SubscriberName, cfg.ConsumerGroup).
		Return(nil)
	mockHeartbeatStore.EXPECT().
		PurgeStaleForTenants(gomock.Any(), []string{testTenant}, "test-topic", cfg.ConsumerGroup, heartbeatPurgeAfterLeaseDurations*cfg.LeaseDurationMs).
		Return(nil)
	mockLeaseStore.EXPECT().
		PurgeStaleForTenants(gomock.Any(), []string{testTenant}, "test-topic", cfg.ConsumerGroup, leasePurgeAfterLeaseDurations*cfg.LeaseDurationMs).
		Return(nil)

	s := NewSubscriber(
		zaptest.NewLogger(t).Sugar(),
		tally.NoopScope,
		NewMockmessageStore(ctrl),
		NewMockoffsetStore(ctrl),
		mockLeaseStore,
		mockHeartbeatStore,
		newTestDeliveryStateStore(ctrl),
		[]string{testTenant},
	)
	sub := &subscription{
		topic:      "test-topic",
		config:     cfg,
		deliveryCh: make(chan extqueue.Delivery, 1),
		workers:    make(map[entityqueue.PartitionIdentity]*partitionWorker),
	}

	s.runLeaseTick(context.Background(), sub, time.Second, []any{"topic", sub.topic})
}

func TestSubscriber_ActiveSubscribersFailureKeepsWorkers(t *testing.T) {
	ctrl := gomock.NewController(t)
	mockLeaseStore := NewMockpartitionLeaseStore(ctrl)
	mockHeartbeatStore := NewMocksubscriberHeartbeatStore(ctrl)
	cfg := testSubscriptionConfig()
	cfg.PollIntervalMs = int64(time.Hour / time.Millisecond)
	activeErr := errors.New("active subscribers unavailable")
	partition := entityqueue.PartitionIdentity{Tenant: testTenant, PartitionKey: "p1"}

	mockLeaseStore.EXPECT().
		DiscoverPartitions(gomock.Any(), []string{testTenant}, "test-topic").
		Return(map[string][]string{testTenant: {partition.PartitionKey}}, nil)
	mockLeaseStore.EXPECT().
		GetLeasedPartitionsForTenants(gomock.Any(), []string{testTenant}, "test-topic", cfg.SubscriberName, cfg.ConsumerGroup).
		Return(map[string][]string{testTenant: {partition.PartitionKey}}, nil)
	mockLeaseStore.EXPECT().
		GetAllLeasesForTenants(gomock.Any(), []string{testTenant}, "test-topic", cfg.ConsumerGroup).
		Return(map[string][]leaseInfo{}, nil)
	mockHeartbeatStore.EXPECT().
		ActiveSubscribersForTenants(gomock.Any(), []string{testTenant}, "test-topic", cfg.ConsumerGroup, cfg.LeaseDurationMs).
		Return(nil, activeErr)

	s := NewSubscriber(
		zaptest.NewLogger(t).Sugar(),
		tally.NoopScope,
		NewMockmessageStore(ctrl),
		NewMockoffsetStore(ctrl),
		mockLeaseStore,
		mockHeartbeatStore,
		newTestDeliveryStateStore(ctrl),
		[]string{testTenant},
	)
	failedWorkerDone := make(chan struct{})
	close(failedWorkerDone)
	sub := &subscription{
		topic:      "test-topic",
		config:     cfg,
		deliveryCh: make(chan extqueue.Delivery, 1),
		workers: map[entityqueue.PartitionIdentity]*partitionWorker{
			partition: {
				cancelFunc: func() {},
				done:       failedWorkerDone,
			},
		},
	}

	err := s.discoverAndReconcileWorkers(context.Background(), sub, false)
	require.ErrorIs(t, err, activeErr)
	assert.Contains(t, sub.workers, partition)
	assert.Equal(t, []entityqueue.PartitionIdentity{partition}, sub.lastDiscoveredPartitions)
}

func TestSubscriber_GetAllLeasesFailureKeepsWorkers(t *testing.T) {
	ctrl := gomock.NewController(t)
	mockLeaseStore := NewMockpartitionLeaseStore(ctrl)
	mockHeartbeatStore := NewMocksubscriberHeartbeatStore(ctrl)
	cfg := testSubscriptionConfig()
	cfg.PollIntervalMs = int64(time.Hour / time.Millisecond)
	leasesErr := errors.New("all leases unavailable")
	partition := entityqueue.PartitionIdentity{Tenant: testTenant, PartitionKey: "p1"}

	mockLeaseStore.EXPECT().
		DiscoverPartitions(gomock.Any(), []string{testTenant}, "test-topic").
		Return(map[string][]string{testTenant: {partition.PartitionKey}}, nil)
	mockLeaseStore.EXPECT().
		GetLeasedPartitionsForTenants(gomock.Any(), []string{testTenant}, "test-topic", cfg.SubscriberName, cfg.ConsumerGroup).
		Return(map[string][]string{testTenant: {partition.PartitionKey}}, nil)
	mockLeaseStore.EXPECT().
		GetAllLeasesForTenants(gomock.Any(), []string{testTenant}, "test-topic", cfg.ConsumerGroup).
		Return(nil, leasesErr)

	s := NewSubscriber(
		zaptest.NewLogger(t).Sugar(),
		tally.NoopScope,
		NewMockmessageStore(ctrl),
		NewMockoffsetStore(ctrl),
		mockLeaseStore,
		mockHeartbeatStore,
		newTestDeliveryStateStore(ctrl),
		[]string{testTenant},
	)
	failedWorkerDone := make(chan struct{})
	close(failedWorkerDone)
	sub := &subscription{
		topic:      "test-topic",
		config:     cfg,
		deliveryCh: make(chan extqueue.Delivery, 1),
		workers: map[entityqueue.PartitionIdentity]*partitionWorker{
			partition: {
				cancelFunc: func() {},
				done:       failedWorkerDone,
			},
		},
	}

	err := s.discoverAndReconcileWorkers(context.Background(), sub, false)
	require.ErrorIs(t, err, leasesErr)
	assert.Contains(t, sub.workers, partition)
	assert.Equal(t, []entityqueue.PartitionIdentity{partition}, sub.lastDiscoveredPartitions)
}

func TestSubscriber_DiscoverAppliesFairSharePerTenant(t *testing.T) {
	ctrl := gomock.NewController(t)
	mockLeaseStore := NewMockpartitionLeaseStore(ctrl)
	mockHeartbeatStore := NewMocksubscriberHeartbeatStore(ctrl)
	cfg := testSubscriptionConfig()
	cfg.PollIntervalMs = int64(time.Hour / time.Millisecond)
	tenantA, tenantB := "tenant-a", "tenant-b"
	tenants := []string{tenantA, tenantB}
	discoveredA := []string{"a1", "a2", "a3", "a4"}
	discoveredB := []string{"b1", "b2", "b3"}

	mockLeaseStore.EXPECT().
		DiscoverPartitions(gomock.Any(), tenants, "test-topic").
		Return(map[string][]string{tenantA: discoveredA, tenantB: discoveredB}, nil)
	mockLeaseStore.EXPECT().
		GetLeasedPartitionsForTenants(gomock.Any(), tenants, "test-topic", cfg.SubscriberName, cfg.ConsumerGroup).
		Return(map[string][]string{}, nil)
	mockLeaseStore.EXPECT().
		GetAllLeasesForTenants(gomock.Any(), tenants, "test-topic", cfg.ConsumerGroup).
		Return(map[string][]leaseInfo{}, nil)
	mockHeartbeatStore.EXPECT().
		ActiveSubscribersForTenants(gomock.Any(), tenants, "test-topic", cfg.ConsumerGroup, cfg.LeaseDurationMs).
		Return(map[string][]string{
			tenantA: {cfg.SubscriberName, "peer"},
			tenantB: {cfg.SubscriberName},
		}, nil)
	for _, pk := range discoveredA[:2] {
		mockLeaseStore.EXPECT().
			TryAcquireLease(gomock.Any(), tenantA, "test-topic", pk, cfg.SubscriberName, cfg.ConsumerGroup, cfg.LeaseDurationMs).
			Return(true, nil)
	}
	for _, pk := range discoveredB {
		mockLeaseStore.EXPECT().
			TryAcquireLease(gomock.Any(), tenantB, "test-topic", pk, cfg.SubscriberName, cfg.ConsumerGroup, cfg.LeaseDurationMs).
			Return(true, nil)
	}

	s := NewSubscriber(
		zaptest.NewLogger(t).Sugar(),
		tally.NoopScope,
		NewMockmessageStore(ctrl),
		NewMockoffsetStore(ctrl),
		mockLeaseStore,
		mockHeartbeatStore,
		newTestDeliveryStateStore(ctrl),
		tenants,
	)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sub := &subscription{
		topic:      "test-topic",
		config:     cfg,
		deliveryCh: make(chan extqueue.Delivery, 8),
		workers:    make(map[entityqueue.PartitionIdentity]*partitionWorker),
	}

	require.NoError(t, s.discoverAndReconcileWorkers(ctx, sub, false))
	s.stopAllWorkers(sub)
}

func TestSubscriber_DrainedPartitionKeepsOffsetWhenLeaseReleaseFails(t *testing.T) {
	ctrl := gomock.NewController(t)
	mockLeaseStore := NewMockpartitionLeaseStore(ctrl)
	cfg := testSubscriptionConfig()
	partition := entityqueue.PartitionIdentity{Tenant: testTenant, PartitionKey: "drained"}

	mockLeaseStore.EXPECT().
		DiscoverPartitions(gomock.Any(), []string{testTenant}, "test-topic").
		Return(map[string][]string{}, nil)
	mockLeaseStore.EXPECT().
		GetLeasedPartitionsForTenants(gomock.Any(), []string{testTenant}, "test-topic", cfg.SubscriberName, cfg.ConsumerGroup).
		Return(map[string][]string{testTenant: {partition.PartitionKey}}, nil)
	mockLeaseStore.EXPECT().
		GetAllLeasesForTenants(gomock.Any(), []string{testTenant}, "test-topic", cfg.ConsumerGroup).
		Return(map[string][]leaseInfo{}, nil)
	mockLeaseStore.EXPECT().
		ReleaseLease(gomock.Any(), testTenant, "test-topic", partition.PartitionKey, cfg.SubscriberName, cfg.ConsumerGroup).
		Return(int64(0), errors.New("release failed"))

	s := NewSubscriber(
		zaptest.NewLogger(t).Sugar(),
		tally.NoopScope,
		NewMockmessageStore(ctrl),
		NewMockoffsetStore(ctrl),
		mockLeaseStore,
		newTestHeartbeatStore(ctrl),
		newTestDeliveryStateStore(ctrl),
		[]string{testTenant},
	)
	workerDone := make(chan struct{})
	close(workerDone)
	sub := &subscription{
		topic:      "test-topic",
		config:     cfg,
		deliveryCh: make(chan extqueue.Delivery),
		workers: map[entityqueue.PartitionIdentity]*partitionWorker{
			partition: {
				cancelFunc: func() {},
				done:       workerDone,
			},
		},
		drainedSince: map[entityqueue.PartitionIdentity]time.Time{partition: time.Now().Add(-time.Hour)},
	}

	require.NoError(t, s.discoverAndReconcileWorkers(context.Background(), sub, true))
	assert.Contains(t, sub.drainedSince, partition)
}

func TestSubscriber_ReleaseAllLeasesContinuesAfterErrors(t *testing.T) {
	ctrl := gomock.NewController(t)
	mockLeaseStore := NewMockpartitionLeaseStore(ctrl)
	releaseErr := errors.New("release failed")
	cfg := testSubscriptionConfig()
	tenants := []string{"tenant-1", "tenant-2", "tenant-3"}

	mockLeaseStore.EXPECT().
		ReleaseOwnedLeases(gomock.Any(), []string{"tenant-1"}, "test-topic", cfg.SubscriberName, cfg.ConsumerGroup).
		Return(int64(0), releaseErr)
	mockLeaseStore.EXPECT().
		ReleaseOwnedLeases(gomock.Any(), []string{"tenant-2"}, "test-topic", cfg.SubscriberName, cfg.ConsumerGroup).
		Return(int64(0), nil)
	mockLeaseStore.EXPECT().
		ReleaseOwnedLeases(gomock.Any(), []string{"tenant-3"}, "test-topic", cfg.SubscriberName, cfg.ConsumerGroup).
		Return(int64(0), nil)

	s := NewSubscriber(
		zaptest.NewLogger(t).Sugar(), tally.NoopScope,
		NewMockmessageStore(ctrl), NewMockoffsetStore(ctrl),
		mockLeaseStore, NewMocksubscriberHeartbeatStore(ctrl),
		NewMockdeliveryStateStore(ctrl),
		tenants,
	)
	sub := &subscription{topic: "test-topic", config: cfg}

	err := s.releaseAllLeases(context.Background(), sub)
	require.ErrorIs(t, err, releaseErr)
}

func TestSubscriber_DeregisterHeartbeatContinuesAfterErrors(t *testing.T) {
	ctrl := gomock.NewController(t)
	mockHeartbeatStore := NewMocksubscriberHeartbeatStore(ctrl)
	deregisterErr := errors.New("deregistration failed")
	cfg := testSubscriptionConfig()
	tenants := []string{"tenant-1", "tenant-2", "tenant-3"}

	mockHeartbeatStore.EXPECT().
		DeregisterForTenants(gomock.Any(), tenants, "test-topic", cfg.SubscriberName, cfg.ConsumerGroup).
		Return(deregisterErr)

	s := NewSubscriber(
		zaptest.NewLogger(t).Sugar(), tally.NoopScope,
		NewMockmessageStore(ctrl), NewMockoffsetStore(ctrl),
		NewMockpartitionLeaseStore(ctrl), mockHeartbeatStore,
		NewMockdeliveryStateStore(ctrl),
		tenants,
	)
	sub := &subscription{topic: "test-topic", config: cfg}

	err := s.deregisterHeartbeat(context.Background(), sub)
	require.ErrorIs(t, err, deregisterErr)
}

// TestSubscriber_PartitionWorkerPollAndDeliver verifies a partition worker delivers messages.
func TestSubscriber_PartitionWorkerPollAndDeliver(t *testing.T) {
	ctrl := gomock.NewController(t)

	mockMessageStore := NewMockmessageStore(ctrl)
	mockOffsetStore := NewMockoffsetStore(ctrl)
	mockLeaseStore := NewMockpartitionLeaseStore(ctrl)
	mockDeliveryState := NewMockdeliveryStateStore(ctrl)
	metricsScope := tally.NewTestScope("test", nil)

	s := NewSubscriber(
		zaptest.NewLogger(t).Sugar(),
		metricsScope,
		mockMessageStore,
		mockOffsetStore,
		mockLeaseStore,
		newTestHeartbeatStore(ctrl),
		mockDeliveryState,
		[]string{testTenant},
	)

	cfg := testSubscriptionConfig()
	deliveryCh := make(chan extqueue.Delivery, 10)
	sub := &subscription{
		topic:      "test_topic",
		config:     cfg,
		deliveryCh: deliveryCh,
		workers:    make(map[entityqueue.PartitionIdentity]*partitionWorker),
	}

	ctx := context.Background()

	mockOffsetStore.EXPECT().Initialize(gomock.Any(), testTenant, "test_topic", "part-1", cfg.ConsumerGroup).Return(nil)
	mockOffsetStore.EXPECT().GetAckedOffset(gomock.Any(), testTenant, "test_topic", "part-1", cfg.ConsumerGroup).Return(int64(0), nil)

	row := messageRow{
		ID:           "msg-1",
		Offset:       1,
		PartitionKey: "part-1",
		Payload:      []byte("payload"),
		PublishedAt:  time.Now().UnixMilli(),
	}
	mockMessageStore.EXPECT().FetchByOffset(gomock.Any(), testTenant, "test_topic", "part-1", int64(0), cfg.BatchSize).
		Return([]messageRow{row}, nil)

	// Delivery state checks — GetDeliveryState returns not-found (new message)
	mockDeliveryState.EXPECT().GetDeliveryState(gomock.Any(), cfg.ConsumerGroup, testTenant, "test_topic", "part-1", int64(1)).Return(DeliveryState{}, false, nil)
	// MarkDelivered returns retry count 0 (first delivery)
	mockDeliveryState.EXPECT().MarkDelivered(gomock.Any(), cfg.ConsumerGroup, testTenant, "test_topic", "part-1", int64(1), cfg.VisibilityTimeoutMs).Return(0, nil)

	mockMessageStore.EXPECT().GetOffsetsAbove(gomock.Any(), testTenant, "test_topic", "part-1", int64(0), watermarkAdvancementLimit).Return([]int64{1}, nil)
	mockDeliveryState.EXPECT().AdvanceWatermark(gomock.Any(), cfg.ConsumerGroup, testTenant, "test_topic", "part-1", int64(0), []int64{1}).Return(int64(0), nil)

	w := newTestPartitionWorker(s, sub)

	_, err := w.pollAndDeliver(ctx)
	require.NoError(t, err)

	// Verify message was delivered
	select {
	case del := <-deliveryCh:
		assert.Equal(t, "msg-1", del.Message().ID)
		assert.Equal(t, cfg.SubscriberName, del.Metadata()[logLeasedBy])
		assert.Equal(t, cfg.ConsumerGroup, del.Metadata()[logConsumerGroup])
	default:
		t.Fatal("expected delivery but channel was empty")
	}

	// Verify offset was initialized only once
	assert.True(t, w.offsetInitialized)

	// The partition key is deliberately absent: topics partitioned by an entity
	// ID mint a key per request, batch or build, and tally never reclaims the
	// subscope a tag value creates. Partition identity stays in the logs.
	snapshot := metricsScope.Snapshot()
	var foundStart bool
	for _, counter := range snapshot.Counters() {
		if counter.Name() == "test.subscriber.poll.start" {
			foundStart = true
			assert.Equal(t, "test_topic", counter.Tags()["topic"])
			assert.NotContains(t, counter.Tags(), "partition_key")
		}
	}
	assert.True(t, foundStart, "expected poll.start counter")

	var foundFinish bool
	for _, histogram := range snapshot.Histograms() {
		if histogram.Name() == "test.subscriber.poll.finish" {
			foundFinish = true
			assert.Equal(t, "success", histogram.Tags()["result"])
			assert.Equal(t, "test_topic", histogram.Tags()["topic"])
			assert.NotContains(t, histogram.Tags(), "partition_key")
		}
		assert.NotContains(t, histogram.Name(), "poll.latency")
	}
	assert.True(t, foundFinish, "expected poll.finish histogram")
}

// Garbage collection is due by elapsed time, however many polls that took: a
// partition that delivers on every poll is still collected, and one that polls
// often is not collected more often.
func TestSubscriber_PollAndDeliver_GCOnBusyPartition(t *testing.T) {
	ctrl := gomock.NewController(t)

	mockMessageStore := NewMockmessageStore(ctrl)
	mockOffsetStore := NewMockoffsetStore(ctrl)
	mockLeaseStore := NewMockpartitionLeaseStore(ctrl)

	s := setupSubscriberTest(t, mockMessageStore, mockOffsetStore, mockLeaseStore).(*subscriber)

	cfg := testSubscriptionConfig()
	deliveryCh := make(chan extqueue.Delivery, 10)
	sub := &subscription{
		topic:      "test_topic",
		config:     cfg,
		deliveryCh: deliveryCh,
		workers:    make(map[entityqueue.PartitionIdentity]*partitionWorker),
	}
	w := newTestPartitionWorker(s, sub)

	row := messageRow{
		ID:           "msg-1",
		Offset:       1,
		PartitionKey: "part-1",
		Payload:      []byte("payload"),
		PublishedAt:  time.Now().UnixMilli(),
	}
	// Every poll delivers one message, so the partition never idles.
	mockMessageStore.EXPECT().FetchByOffset(gomock.Any(), testTenant, "test_topic", "part-1", int64(0), cfg.BatchSize).
		Return([]messageRow{row}, nil).Times(3)
	mockOffsetStore.EXPECT().Initialize(gomock.Any(), testTenant, "test_topic", "part-1", cfg.ConsumerGroup).Return(nil)

	mockOffsetStore.EXPECT().GetMinAckedOffset(gomock.Any(), testTenant, "test_topic", "part-1").Return(int64(1), true, nil)
	mockMessageStore.EXPECT().GarbageCollect(gomock.Any(), testTenant, "test_topic", "part-1", int64(1)).Return(int64(1), nil)

	ctx := context.Background()
	for i := 0; i < 3; i++ {
		if i == 1 {
			w.lastGC = time.Now().Add(-time.Hour)
		}
		_, err := w.pollAndDeliver(ctx)
		require.NoError(t, err)
		select {
		case <-deliveryCh:
		default:
			t.Fatal("expected a delivery on every busy poll")
		}
	}
}

// TestSubscriber_PollAndDeliver_PostponedBarrier verifies that a postponed
// message halts the partition scan (barrier), while a nacked message is
// skipped and later offsets keep flowing.
func TestSubscriber_PollAndDeliver_PostponedBarrier(t *testing.T) {
	tests := []struct {
		name string
		// state of the first row (offset 1); rows 2 and 3 have no delivery state
		firstRowState DeliveryState
		// expectDeliveries is how many of the later rows are delivered
		expectDeliveries int
	}{
		{
			name: "postponed row is a barrier, later offsets wait",
			firstRowState: DeliveryState{
				Acked:          false,
				InvisibleUntil: time.Now().UnixMilli() + 60000,
				Postponed:      true,
			},
			expectDeliveries: 0,
		},
		{
			name: "nacked row is skipped, later offsets flow",
			firstRowState: DeliveryState{
				Acked:          false,
				InvisibleUntil: time.Now().UnixMilli() + 60000,
				Postponed:      false,
			},
			expectDeliveries: 2,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			defer ctrl.Finish()

			mockMessageStore := NewMockmessageStore(ctrl)
			mockOffsetStore := NewMockoffsetStore(ctrl)
			mockLeaseStore := NewMockpartitionLeaseStore(ctrl)
			mockDeliveryState := NewMockdeliveryStateStore(ctrl)

			s := NewSubscriber(
				zaptest.NewLogger(t).Sugar(),
				tally.NoopScope,
				mockMessageStore,
				mockOffsetStore,
				mockLeaseStore,
				newTestHeartbeatStore(ctrl),
				mockDeliveryState,
				[]string{testTenant},
			)

			cfg := testSubscriptionConfig()
			deliveryCh := make(chan extqueue.Delivery, 10)
			sub := &subscription{
				topic:      "test_topic",
				config:     cfg,
				deliveryCh: deliveryCh,
				workers:    make(map[entityqueue.PartitionIdentity]*partitionWorker),
			}

			ctx := context.Background()

			mockOffsetStore.EXPECT().Initialize(gomock.Any(), testTenant, "test_topic", "part-1", cfg.ConsumerGroup).Return(nil)
			mockOffsetStore.EXPECT().GetAckedOffset(gomock.Any(), testTenant, "test_topic", "part-1", cfg.ConsumerGroup).Return(int64(0), nil)

			rows := []messageRow{
				{ID: "msg-1", Offset: 1, PartitionKey: "part-1", Payload: []byte("p1"), PublishedAt: time.Now().UnixMilli()},
				{ID: "msg-2", Offset: 2, PartitionKey: "part-1", Payload: []byte("p2"), PublishedAt: time.Now().UnixMilli()},
				{ID: "msg-3", Offset: 3, PartitionKey: "part-1", Payload: []byte("p3"), PublishedAt: time.Now().UnixMilli()},
			}
			mockMessageStore.EXPECT().FetchByOffset(gomock.Any(), testTenant, "test_topic", "part-1", int64(0), cfg.BatchSize).
				Return(rows, nil)

			mockDeliveryState.EXPECT().GetDeliveryState(gomock.Any(), cfg.ConsumerGroup, testTenant, "test_topic", "part-1", int64(1)).
				Return(tt.firstRowState, true, nil)
			if tt.expectDeliveries > 0 {
				for _, offset := range []int64{2, 3} {
					mockDeliveryState.EXPECT().GetDeliveryState(gomock.Any(), cfg.ConsumerGroup, testTenant, "test_topic", "part-1", offset).
						Return(DeliveryState{}, false, nil)
					mockDeliveryState.EXPECT().MarkDelivered(gomock.Any(), cfg.ConsumerGroup, testTenant, "test_topic", "part-1", offset, cfg.VisibilityTimeoutMs).
						Return(0, nil)
				}
			}

			mockMessageStore.EXPECT().GetOffsetsAbove(gomock.Any(), testTenant, "test_topic", "part-1", int64(0), watermarkAdvancementLimit).Return(nil, nil)
			mockDeliveryState.EXPECT().AdvanceWatermark(gomock.Any(), cfg.ConsumerGroup, testTenant, "test_topic", "part-1", int64(0), gomock.Nil()).Return(int64(0), nil)

			w := newTestPartitionWorker(s, sub)

			_, err := w.pollAndDeliver(ctx)
			require.NoError(t, err)

			delivered := 0
			for {
				select {
				case <-deliveryCh:
					delivered++
					continue
				default:
				}
				break
			}
			assert.Equal(t, tt.expectDeliveries, delivered)
		})
	}
}

// TestSubscriber_StopAllWorkers tests that all workers are stopped gracefully.
func TestSubscriber_StopAllWorkers(t *testing.T) {
	ctrl := gomock.NewController(t)

	mockMessageStore := NewMockmessageStore(ctrl)
	mockOffsetStore := NewMockoffsetStore(ctrl)
	mockLeaseStore := NewMockpartitionLeaseStore(ctrl)

	s := NewSubscriber(
		zaptest.NewLogger(t).Sugar(),
		tally.NoopScope,
		mockMessageStore,
		mockOffsetStore,
		mockLeaseStore,
		newTestHeartbeatStore(ctrl),
		newTestDeliveryStateStore(ctrl),
		[]string{testTenant},
	)

	// Allow worker polling and watermark advancement
	mockOffsetStore.EXPECT().Initialize(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	mockOffsetStore.EXPECT().GetAckedOffset(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(int64(0), nil).AnyTimes()
	mockMessageStore.EXPECT().FetchByOffset(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(nil, nil).AnyTimes()
	mockMessageStore.EXPECT().GetOffsetsAbove(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(nil, nil).AnyTimes()
	mockMessageStore.EXPECT().GarbageCollect(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(int64(0), nil).AnyTimes()
	mockOffsetStore.EXPECT().GetMinAckedOffset(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(int64(0), false, nil).AnyTimes()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sub := &subscription{
		topic:      "test_topic",
		config:     testSubscriptionConfig(),
		deliveryCh: make(chan extqueue.Delivery, 100),
		workers:    make(map[entityqueue.PartitionIdentity]*partitionWorker),
	}

	// Start 3 workers
	s.startPartitionWorker(ctx, sub, entityqueue.PartitionIdentity{Tenant: testTenant, PartitionKey: "part-1"})
	s.startPartitionWorker(ctx, sub, entityqueue.PartitionIdentity{Tenant: testTenant, PartitionKey: "part-2"})
	s.startPartitionWorker(ctx, sub, entityqueue.PartitionIdentity{Tenant: testTenant, PartitionKey: "part-3"})

	sub.workersMu.Lock()
	assert.Equal(t, 3, len(sub.workers))
	sub.workersMu.Unlock()

	// Collect done channels before stopping
	sub.workersMu.Lock()
	var doneChans []chan struct{}
	for _, w := range sub.workers {
		doneChans = append(doneChans, w.done)
	}
	sub.workersMu.Unlock()

	// Stop all workers
	s.stopAllWorkers(sub)

	// Verify all done channels are closed (test timeout handles hangs)
	for _, doneCh := range doneChans {
		<-doneCh
	}
}

func TestPartitionWorker_RunPollErrorLogging(t *testing.T) {
	tests := []struct {
		name             string
		pollError        func(context.Context) error
		cancelDuringPoll bool
		expectedLogError string
	}{
		{
			name: "worker cancellation during stop is not an error",
			pollError: func(ctx context.Context) error {
				<-ctx.Done()
				return ctx.Err()
			},
			cancelDuringPoll: true,
		},
		{
			name: "store cancellation on active worker is logged",
			pollError: func(context.Context) error {
				return context.Canceled
			},
			expectedLogError: "get acked offset: context canceled",
		},
		{
			name: "store failure is logged",
			pollError: func(context.Context) error {
				return errors.New("store unavailable")
			},
			expectedLogError: "get acked offset: store unavailable",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			mockMessageStore := NewMockmessageStore(ctrl)
			mockOffsetStore := NewMockoffsetStore(ctrl)
			mockLeaseStore := NewMockpartitionLeaseStore(ctrl)

			pollStarted := make(chan struct{}, 1)
			mockOffsetStore.EXPECT().Initialize(gomock.Any(), testTenant, "test_topic", "part-1", "test-consumer").Return(nil)
			mockOffsetStore.EXPECT().GetAckedOffset(gomock.Any(), testTenant, "test_topic", "part-1", "test-consumer").DoAndReturn(
				func(ctx context.Context, _, _, _, _ string) (int64, error) {
					select {
					case pollStarted <- struct{}{}:
					default:
					}
					return 0, tt.pollError(ctx)
				},
			).AnyTimes()

			core, logs := observer.New(zap.DebugLevel)
			s := NewSubscriber(
				zap.New(core).Sugar(),
				tally.NoopScope,
				mockMessageStore,
				mockOffsetStore,
				mockLeaseStore,
				newTestHeartbeatStore(ctrl),
				newTestDeliveryStateStore(ctrl),
				[]string{testTenant},
			)
			s.OnSignal = make(chan HookSignal, 1)
			cfg := testSubscriptionConfig()
			cfg.PollIntervalMs = 1
			sub := &subscription{
				topic:      "test_topic",
				config:     cfg,
				deliveryCh: make(chan extqueue.Delivery, 1),
			}
			worker := newTestPartitionWorker(s, sub)

			ctx, cancel := context.WithCancel(context.Background())
			sub.workerWg.Add(1)
			go worker.run(ctx)

			<-pollStarted
			if tt.cancelDuringPoll {
				cancel()
			} else {
				<-s.OnSignal
				cancel()
			}
			<-worker.done

			pollFailures := logs.FilterMessage("poll failed").All()
			stoppedPolls := logs.FilterMessage("poll canceled while stopping partition worker").All()
			if tt.expectedLogError != "" {
				require.NotEmpty(t, pollFailures)
				for _, entry := range pollFailures {
					assert.Equal(t, zap.ErrorLevel, entry.Level)
					assert.Equal(t, tt.expectedLogError, entry.ContextMap()["error"])
				}
			} else {
				assert.Empty(t, pollFailures)
				require.Len(t, stoppedPolls, 1)
				assert.Equal(t, zap.DebugLevel, stoppedPolls[0].Level)
			}
		})
	}
}

func TestSubscriber_FairShareCap(t *testing.T) {
	tests := []struct {
		name       string
		self       string
		active     []string // as returned by the heartbeat store, deliberately unsorted
		owned      []string
		discovered []string
		want       int
	}{
		{
			// The starvation case: P=12, N=5. Independent ceil caps were 3
			// for every rank (sum 15), so 3/3/3/3/0 was stable. Remainder
			// caps are 3,3,2,2,2 (sum 12): rank 0 gets the remainder…
			name:       "uneven split first rank gets remainder",
			self:       "s1",
			active:     []string{"s3", "s1", "s5", "s2", "s4"},
			discovered: partitionKeysN(12),
			want:       3,
		},
		{
			// …and the last rank gets the floor, not zero-forever.
			name:       "uneven split last rank gets floor",
			self:       "s5",
			active:     []string{"s3", "s1", "s5", "s2", "s4"},
			discovered: partitionKeysN(12),
			want:       2,
		},
		{
			name:       "even split",
			self:       "s2",
			active:     []string{"s2", "s1"},
			discovered: partitionKeysN(4),
			want:       2,
		},
		{
			name:       "single subscriber is unlimited",
			self:       "s1",
			active:     []string{"s1"},
			discovered: partitionKeysN(4),
			want:       0,
		},
		{
			// P < N: the remainder share is 0 for high ranks, but the cap
			// keeps the historical minimum of 1 — with fewer partitions than
			// subscribers somebody idles regardless, and the floor preserves
			// the maxPart=0-means-unlimited contract.
			name:       "fewer partitions than subscribers floors at one",
			self:       "s4",
			active:     []string{"s1", "s2", "s3", "s4"},
			discovered: partitionKeysN(2),
			want:       1,
		},
		{
			// Own heartbeat missing from the active list (write failed this
			// interval): conservative ceil over n+1 contenders, never
			// unlimited.
			name:       "missing own heartbeat falls back to ceil",
			self:       "s-missing",
			active:     []string{"s1", "s2"},
			discovered: partitionKeysN(9),
			want:       3,
		},
		{
			name:       "owned and discovered are unioned",
			self:       "s1",
			active:     []string{"s1", "s2"},
			owned:      []string{"pk-00", "pk-extra"},
			discovered: []string{"pk-00", "pk-01", "pk-02"},
			want:       2, // union = 4 partitions, rank 0 of 2 -> 2
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			s := NewSubscriber(
				zaptest.NewLogger(t).Sugar(), tally.NoopScope,
				NewMockmessageStore(ctrl), NewMockoffsetStore(ctrl),
				NewMockpartitionLeaseStore(ctrl), NewMocksubscriberHeartbeatStore(ctrl),
				NewMockdeliveryStateStore(ctrl),
				[]string{testTenant},
			)
			sub := &subscription{
				topic:  "test-topic",
				config: extqueue.DefaultSubscriptionConfig(tt.self, "test-cg"),
			}

			got := s.fairShareCap(sub, tt.owned, tt.discovered, tt.active)
			assert.Equal(t, tt.want, got)
		})
	}

	// The anti-starvation invariant: whenever P >= N, per-rank caps sum to
	// exactly P, so no combination of at-cap subscribers can leave a
	// subscriber starved or a partition unclaimed.
	t.Run("caps sum to partition total", func(t *testing.T) {
		for n := 2; n <= 6; n++ {
			for p := n; p <= 13; p++ {
				active := make([]string, n)
				for i := range active {
					active[i] = fmt.Sprintf("s%d", i)
				}

				ctrl := gomock.NewController(t)
				s := NewSubscriber(
					zaptest.NewLogger(t).Sugar(), tally.NoopScope,
					NewMockmessageStore(ctrl), NewMockoffsetStore(ctrl),
					NewMockpartitionLeaseStore(ctrl), NewMocksubscriberHeartbeatStore(ctrl),
					NewMockdeliveryStateStore(ctrl),
					[]string{testTenant},
				)

				sum := 0
				for _, self := range active {
					sub := &subscription{
						topic:  "test-topic",
						config: extqueue.DefaultSubscriptionConfig(self, "test-cg"),
					}
					cap := s.fairShareCap(sub, nil, partitionKeysN(p), active)
					sum += cap
				}
				require.Equal(t, p, sum, "n=%d p=%d", n, p)
			}
		}
	})
}

func TestReportedFairShareCap(t *testing.T) {
	assert.Equal(t, 2, reportedFairShareCap(2, []string{"a"}, []string{"b", "c"}))
	assert.Equal(t, 2, reportedFairShareCap(0, []string{"a"}, []string{"a", "b"}))
	owned, cap := 1, reportedFairShareCap(0, []string{"part-1"}, []string{"part-1"})
	assert.Equal(t, 1, cap)
	assert.LessOrEqual(t, owned, cap)
}

func TestDeliverableSince(t *testing.T) {
	const publishedAt int64 = 1_000_000

	tests := []struct {
		name  string
		state DeliveryState
		found bool
		want  int64
	}{
		{
			name: "first delivery counts from publish",
			want: publishedAt,
		},
		{
			name:  "postponed redelivery counts from the end of the postpone",
			state: DeliveryState{InvisibleUntil: publishedAt + 120_000, Postponed: true},
			found: true,
			want:  publishedAt + 120_000,
		},
		{
			name:  "nacked redelivery counts from the end of the backoff",
			state: DeliveryState{InvisibleUntil: publishedAt + 5_000, RetryCount: 1},
			found: true,
			want:  publishedAt + 5_000,
		},
		{
			name:  "state without an invisibility window counts from publish",
			found: true,
			want:  publishedAt,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, deliverableSince(publishedAt, tt.state, tt.found))
		})
	}
}

// partitionKeysN generates n distinct partition keys.
func partitionKeysN(n int) []string {
	keys := make([]string, n)
	for i := range keys {
		keys[i] = fmt.Sprintf("pk-%02d", i)
	}
	return keys
}

func tenantPartitionKeys(tenant string, partitions []string) []entityqueue.PartitionIdentity {
	keys := make([]entityqueue.PartitionIdentity, len(partitions))
	for i, partition := range partitions {
		keys[i] = entityqueue.PartitionIdentity{Tenant: tenant, PartitionKey: partition}
	}
	return keys
}

func TestSubscriber_RebalanceReleasesExcess(t *testing.T) {
	ctrl := gomock.NewController(t)

	// Two active subscribers, four partitions: self is rank 0 -> cap 2.
	mockLease := NewMockpartitionLeaseStore(ctrl)
	mockLease.EXPECT().
		ReleaseLease(gomock.Any(), testTenant, "test-topic", "pk-c", "s1", "test-cg").
		Return(int64(1), nil)
	mockLease.EXPECT().
		ReleaseLease(gomock.Any(), testTenant, "test-topic", "pk-d", "s1", "test-cg").
		Return(int64(1), nil)

	s := NewSubscriber(
		zaptest.NewLogger(t).Sugar(), tally.NoopScope,
		NewMockmessageStore(ctrl), NewMockoffsetStore(ctrl),
		mockLease, NewMocksubscriberHeartbeatStore(ctrl), NewMockdeliveryStateStore(ctrl),
		[]string{testTenant},
	)
	sub := &subscription{
		topic:   "test-topic",
		config:  extqueue.DefaultSubscriptionConfig("s1", "test-cg"),
		workers: make(map[entityqueue.PartitionIdentity]*partitionWorker),
	}

	owned := []string{"pk-d", "pk-a", "pk-c", "pk-b"}
	released, err := s.rebalance(context.Background(), sub, testTenant, owned, []string{"s1", "s2"})
	require.NoError(t, err)
	assert.Equal(t, []string{"pk-c", "pk-d"}, released)
	// The caller's slice is shared with lease renewal and must not be
	// reordered (regression: rebalance used to sort it in place, making the
	// subsequent renewal hit the released tail and log ErrLeaseExpired).
	assert.Equal(t, []string{"pk-d", "pk-a", "pk-c", "pk-b"}, owned)
}

func TestSubscriber_RebalanceUnderCapReleasesNothing(t *testing.T) {
	ctrl := gomock.NewController(t)

	s := NewSubscriber(
		zaptest.NewLogger(t).Sugar(), tally.NoopScope,
		NewMockmessageStore(ctrl), NewMockoffsetStore(ctrl),
		NewMockpartitionLeaseStore(ctrl), NewMocksubscriberHeartbeatStore(ctrl), NewMockdeliveryStateStore(ctrl),
		[]string{testTenant},
	)
	sub := &subscription{
		topic:   "test-topic",
		config:  extqueue.DefaultSubscriptionConfig("s1", "test-cg"),
		workers: make(map[entityqueue.PartitionIdentity]*partitionWorker),
		// Four known partitions across two subscribers -> rank-0 cap is 2:
		// owning exactly the cap must shed nothing.
		lastDiscoveredPartitions: tenantPartitionKeys(testTenant, []string{"pk-a", "pk-b", "pk-c", "pk-d"}),
	}

	released, err := s.rebalance(context.Background(), sub, testTenant, []string{"pk-a", "pk-b"}, []string{"s1", "s2"})
	require.NoError(t, err)
	assert.Empty(t, released)
}

func TestUpdateDrainedTracking(t *testing.T) {
	now := time.UnixMilli(1_000_000)
	earlier := now.Add(-time.Minute)
	grace := 30 * time.Second
	partition := func(key string) entityqueue.PartitionIdentity {
		return entityqueue.PartitionIdentity{Tenant: testTenant, PartitionKey: key}
	}

	tests := []struct {
		name        string
		prev        map[entityqueue.PartitionIdentity]time.Time
		owned       []entityqueue.PartitionIdentity
		discovered  []entityqueue.PartitionIdentity
		wantTracked map[entityqueue.PartitionIdentity]time.Time
		wantExpired []entityqueue.PartitionIdentity
	}{
		{
			name:        "owned and discovered is not tracked",
			owned:       []entityqueue.PartitionIdentity{partition("p1")},
			discovered:  []entityqueue.PartitionIdentity{partition("p1")},
			wantTracked: map[entityqueue.PartitionIdentity]time.Time{},
		},
		{
			name:        "freshly drained starts tracking now",
			owned:       []entityqueue.PartitionIdentity{partition("p1")},
			discovered:  nil,
			wantTracked: map[entityqueue.PartitionIdentity]time.Time{partition("p1"): now},
		},
		{
			name:        "already tracked keeps original since time",
			prev:        map[entityqueue.PartitionIdentity]time.Time{partition("p1"): now.Add(-10 * time.Second)},
			owned:       []entityqueue.PartitionIdentity{partition("p1")},
			wantTracked: map[entityqueue.PartitionIdentity]time.Time{partition("p1"): now.Add(-10 * time.Second)},
		},
		{
			name:        "drained past grace expires sorted",
			prev:        map[entityqueue.PartitionIdentity]time.Time{partition("p-b"): earlier, partition("p-a"): earlier, partition("p-young"): now.Add(-time.Second)},
			owned:       []entityqueue.PartitionIdentity{partition("p-b"), partition("p-a"), partition("p-young")},
			wantTracked: map[entityqueue.PartitionIdentity]time.Time{partition("p-a"): earlier, partition("p-b"): earlier, partition("p-young"): now.Add(-time.Second)},
			wantExpired: []entityqueue.PartitionIdentity{partition("p-a"), partition("p-b")},
		},
		{
			name:        "rediscovered partition resets the clock",
			prev:        map[entityqueue.PartitionIdentity]time.Time{partition("p1"): earlier},
			owned:       []entityqueue.PartitionIdentity{partition("p1")},
			discovered:  []entityqueue.PartitionIdentity{partition("p1")},
			wantTracked: map[entityqueue.PartitionIdentity]time.Time{},
		},
		{
			name:        "no longer owned is dropped from tracking",
			prev:        map[entityqueue.PartitionIdentity]time.Time{partition("gone"): earlier},
			owned:       []entityqueue.PartitionIdentity{partition("p1")},
			wantTracked: map[entityqueue.PartitionIdentity]time.Time{partition("p1"): now},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tracked, expired := updateDrainedTracking(tt.prev, tt.owned, tt.discovered, grace, now)
			assert.Equal(t, tt.wantTracked, tracked)
			assert.Equal(t, tt.wantExpired, expired)
		})
	}
}

func TestSubscriber_AcquireUnownedPartitions_LeaseEvents(t *testing.T) {
	cfg := testSubscriptionConfig()
	staleMs := time.Now().UnixMilli() - cfg.LeaseDurationMs - 60_000

	tests := []struct {
		name       string
		leases     []leaseInfo
		wantMsg    string
		wantLevel  zapcore.Level
		wantStolen bool
		wantPrior  string
	}{
		{
			name:      "first claim",
			wantMsg:   "lease acquired",
			wantLevel: zapcore.DebugLevel,
		},
		{
			name: "steal stale owner",
			leases: []leaseInfo{
				{PartitionKey: "part1", LeasedBy: "other-worker", LeaseRenewedAt: staleMs},
			},
			wantMsg:    "lease stolen",
			wantLevel:  zapcore.InfoLevel,
			wantStolen: true,
			wantPrior:  "other-worker",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			mockLeaseStore := NewMockpartitionLeaseStore(ctrl)
			mockLeaseStore.EXPECT().
				TryAcquireLease(gomock.Any(), testTenant, "test-topic", "part1", cfg.SubscriberName, cfg.ConsumerGroup, cfg.LeaseDurationMs).
				Return(true, nil)

			core, logs := observer.New(zap.DebugLevel)
			scope := tally.NewTestScope("test", nil)
			s := NewSubscriber(
				zap.New(core).Sugar(),
				scope,
				NewMockmessageStore(ctrl),
				NewMockoffsetStore(ctrl),
				mockLeaseStore,
				NewMocksubscriberHeartbeatStore(ctrl),
				NewMockdeliveryStateStore(ctrl),
				[]string{testTenant},
			)
			sub := &subscription{topic: "test-topic", config: cfg}
			got := s.acquireUnownedPartitions(context.Background(), sub, testTenant, []string{"part1"}, tt.leases, 0)
			assert.Equal(t, []string{"part1"}, got)

			entries := logs.FilterMessage(tt.wantMsg).All()
			require.Len(t, entries, 1)
			assert.Equal(t, tt.wantLevel, entries[0].Level)
			assert.Equal(t, testTenant, entries[0].ContextMap()[logTenant])
			assert.Equal(t, "test-topic", entries[0].ContextMap()[logTopic])
			assert.Equal(t, cfg.ConsumerGroup, entries[0].ContextMap()[logConsumerGroup])
			assert.Equal(t, cfg.SubscriberName, entries[0].ContextMap()[logLeasedBy])
			assert.Equal(t, "part1", entries[0].ContextMap()[logPartitionKey])
			if tt.wantStolen {
				assert.Equal(t, tt.wantPrior, entries[0].ContextMap()[logPreviousOwner])
			}

			snapshot := scope.Snapshot()
			counter := "test.subscriber.lease.acquired"
			if tt.wantStolen {
				counter = "test.subscriber.lease.stolen"
			}
			assert.Equal(t, int64(1), testCounterValue(t, snapshot, counter, map[string]string{
				logLeasedBy:      cfg.SubscriberName,
				"topic":          "test-topic",
				logTenant:        testTenant,
				logConsumerGroup: cfg.ConsumerGroup,
			}))
			for _, c := range snapshot.Counters() {
				assert.NotContains(t, c.Tags(), "partition_key")
			}
		})
	}
}

func TestSubscriber_LeaseTick_OwnershipSummary(t *testing.T) {
	ctrl := gomock.NewController(t)
	mockLeaseStore := NewMockpartitionLeaseStore(ctrl)
	mockHeartbeatStore := NewMocksubscriberHeartbeatStore(ctrl)
	cfg := testSubscriptionConfig()

	mockLeaseStore.EXPECT().
		GetLeasedPartitionsForTenants(gomock.Any(), []string{testTenant}, "test-topic", cfg.SubscriberName, cfg.ConsumerGroup).
		Return(map[string][]string{testTenant: {"part-1"}}, nil)
	mockHeartbeatStore.EXPECT().
		ActiveSubscribersForTenants(gomock.Any(), []string{testTenant}, "test-topic", cfg.ConsumerGroup, cfg.LeaseDurationMs).
		Return(map[string][]string{testTenant: {cfg.SubscriberName, "other-subscriber"}}, nil)
	mockLeaseStore.EXPECT().
		RenewOwnedLeases(gomock.Any(), []string{testTenant}, "test-topic", cfg.SubscriberName, cfg.ConsumerGroup).
		Return(int64(1), nil)
	mockHeartbeatStore.EXPECT().
		HeartbeatForTenants(gomock.Any(), []string{testTenant}, "test-topic", cfg.SubscriberName, cfg.ConsumerGroup).
		Return(nil)
	mockHeartbeatStore.EXPECT().
		PurgeStaleForTenants(gomock.Any(), []string{testTenant}, "test-topic", cfg.ConsumerGroup, heartbeatPurgeAfterLeaseDurations*cfg.LeaseDurationMs).
		Return(nil)
	mockLeaseStore.EXPECT().
		PurgeStaleForTenants(gomock.Any(), []string{testTenant}, "test-topic", cfg.ConsumerGroup, leasePurgeAfterLeaseDurations*cfg.LeaseDurationMs).
		Return(nil)

	core, logs := observer.New(zap.DebugLevel)
	scope := tally.NewTestScope("test", nil)
	s := NewSubscriber(
		zap.New(core).Sugar(),
		scope,
		NewMockmessageStore(ctrl),
		NewMockoffsetStore(ctrl),
		mockLeaseStore,
		mockHeartbeatStore,
		newTestDeliveryStateStore(ctrl),
		[]string{testTenant},
	)
	sub := &subscription{
		topic:                    "test-topic",
		config:                   cfg,
		deliveryCh:               make(chan extqueue.Delivery, 1),
		workers:                  make(map[entityqueue.PartitionIdentity]*partitionWorker),
		lastDiscoveredPartitions: tenantPartitionKeys(testTenant, []string{"part-1"}),
	}

	s.runLeaseTick(context.Background(), sub, time.Second, []any{logTopic, sub.topic, logLeasedBy, cfg.SubscriberName})

	entries := logs.FilterMessage("lease tick").All()
	require.Len(t, entries, 1)
	fields := entries[0].ContextMap()
	assert.Equal(t, int64(1), fields[logOwnedPartitions])
	assert.Equal(t, int64(1), fields[logRenewed])
	assert.Equal(t, int64(2), fields["active_subscribers"])
	assert.Equal(t, int64(1), fields["fair_share_cap"])
	assert.Equal(t, cfg.SubscriberName, fields[logLeasedBy])

	snapshot := scope.Snapshot()
	assert.Equal(t, int64(1), testCounterValue(t, snapshot, "test.subscriber.lease.renewed", map[string]string{
		logLeasedBy:      cfg.SubscriberName,
		"topic":          "test-topic",
		logTenant:        testTenant,
		logConsumerGroup: cfg.ConsumerGroup,
	}))
	assert.Equal(t, float64(1), testGaugeValue(t, snapshot, "test.subscriber.lease.partitions_owned", map[string]string{
		logLeasedBy:      cfg.SubscriberName,
		"topic":          "test-topic",
		logTenant:        testTenant,
		logConsumerGroup: cfg.ConsumerGroup,
	}))
	assert.Equal(t, float64(2), testGaugeValue(t, snapshot, "test.subscriber.lease.active_subscribers", map[string]string{
		logLeasedBy:      cfg.SubscriberName,
		"topic":          "test-topic",
		logTenant:        testTenant,
		logConsumerGroup: cfg.ConsumerGroup,
	}))
	assert.Equal(t, float64(1), testGaugeValue(t, snapshot, "test.subscriber.lease.fair_share_cap", map[string]string{
		logLeasedBy:      cfg.SubscriberName,
		"topic":          "test-topic",
		logTenant:        testTenant,
		logConsumerGroup: cfg.ConsumerGroup,
	}))
}

func TestSubscriber_RebalanceReleasesExcess_RecordsReason(t *testing.T) {
	ctrl := gomock.NewController(t)
	mockLease := NewMockpartitionLeaseStore(ctrl)
	mockLease.EXPECT().
		ReleaseLease(gomock.Any(), testTenant, "test-topic", "pk-c", "s1", "test-cg").
		Return(int64(1), nil)
	mockLease.EXPECT().
		ReleaseLease(gomock.Any(), testTenant, "test-topic", "pk-d", "s1", "test-cg").
		Return(int64(1), nil)

	core, logs := observer.New(zap.InfoLevel)
	scope := tally.NewTestScope("test", nil)
	s := NewSubscriber(
		zap.New(core).Sugar(), scope,
		NewMockmessageStore(ctrl), NewMockoffsetStore(ctrl),
		mockLease, NewMocksubscriberHeartbeatStore(ctrl), NewMockdeliveryStateStore(ctrl),
		[]string{testTenant},
	)
	sub := &subscription{
		topic:   "test-topic",
		config:  extqueue.DefaultSubscriptionConfig("s1", "test-cg"),
		workers: make(map[entityqueue.PartitionIdentity]*partitionWorker),
	}

	released, err := s.rebalance(context.Background(), sub, testTenant, []string{"pk-d", "pk-a", "pk-c", "pk-b"}, []string{"s1", "s2"})
	require.NoError(t, err)
	assert.Equal(t, []string{"pk-c", "pk-d"}, released)

	entries := logs.FilterMessage("released partition for rebalance").All()
	require.Len(t, entries, 2)
	for _, entry := range entries {
		assert.Equal(t, leaseReasonRebalance, entry.ContextMap()[logReason])
		assert.Equal(t, "s1", entry.ContextMap()[logLeasedBy])
		assert.Contains(t, []string{"pk-c", "pk-d"}, entry.ContextMap()[logPartitionKey])
	}
	assert.Equal(t, int64(2), testCounterValue(t, scope.Snapshot(), "test.subscriber.lease.released", map[string]string{
		logLeasedBy:      "s1",
		"topic":          "test-topic",
		logTenant:        testTenant,
		logConsumerGroup: "test-cg",
		logReason:        leaseReasonRebalance,
	}))
}

func TestSubscriber_UncappedDiscoverDoesNotZeroShareGauges(t *testing.T) {
	ctrl := gomock.NewController(t)
	mockLeaseStore := NewMockpartitionLeaseStore(ctrl)
	cfg := testSubscriptionConfig()
	cfg.PollIntervalMs = int64(time.Hour / time.Millisecond)

	mockLeaseStore.EXPECT().
		DiscoverPartitions(gomock.Any(), []string{testTenant}, "test-topic").
		Return(map[string][]string{testTenant: {"part-1"}}, nil)
	mockLeaseStore.EXPECT().
		GetLeasedPartitionsForTenants(gomock.Any(), []string{testTenant}, "test-topic", cfg.SubscriberName, cfg.ConsumerGroup).
		Return(map[string][]string{testTenant: {"part-1"}}, nil)
	mockLeaseStore.EXPECT().
		GetAllLeasesForTenants(gomock.Any(), []string{testTenant}, "test-topic", cfg.ConsumerGroup).
		Return(map[string][]leaseInfo{
			testTenant: {{PartitionKey: "part-1", LeasedBy: cfg.SubscriberName, LeaseRenewedAt: time.Now().UnixMilli()}},
		}, nil)

	scope := tally.NewTestScope("test", nil)
	s := NewSubscriber(
		zaptest.NewLogger(t).Sugar(),
		scope,
		NewMockmessageStore(ctrl),
		NewMockoffsetStore(ctrl),
		mockLeaseStore,
		newTestHeartbeatStore(ctrl),
		newTestDeliveryStateStore(ctrl),
		[]string{testTenant},
	)
	sub := &subscription{
		topic:      "test-topic",
		config:     cfg,
		deliveryCh: make(chan extqueue.Delivery, 1),
		workers: map[entityqueue.PartitionIdentity]*partitionWorker{
			{Tenant: testTenant, PartitionKey: "part-1"}: {
				cancelFunc: func() {},
				done:       make(chan struct{}),
			},
		},
	}
	s.observeLeaseShare(sub, testTenant, 3, 2)

	require.NoError(t, s.discoverAndReconcileWorkers(context.Background(), sub, true))
	s.stopAllWorkers(sub)

	snapshot := scope.Snapshot()
	assert.Equal(t, float64(1), testGaugeValue(t, snapshot, "test.subscriber.lease.partitions_owned", leaseMetricTags(cfg, testTenant)))
	assert.Equal(t, float64(3), testGaugeValue(t, snapshot, "test.subscriber.lease.active_subscribers", leaseMetricTags(cfg, testTenant)))
	assert.Equal(t, float64(2), testGaugeValue(t, snapshot, "test.subscriber.lease.fair_share_cap", leaseMetricTags(cfg, testTenant)))
}

func TestSubscriber_LeaseTick_SingleSubscriberWritesUniverseCap(t *testing.T) {
	ctrl := gomock.NewController(t)
	mockLeaseStore := NewMockpartitionLeaseStore(ctrl)
	mockHeartbeatStore := NewMocksubscriberHeartbeatStore(ctrl)
	cfg := testSubscriptionConfig()

	mockLeaseStore.EXPECT().
		GetLeasedPartitionsForTenants(gomock.Any(), []string{testTenant}, "test-topic", cfg.SubscriberName, cfg.ConsumerGroup).
		Return(map[string][]string{testTenant: {"part-1"}}, nil)
	mockHeartbeatStore.EXPECT().
		ActiveSubscribersForTenants(gomock.Any(), []string{testTenant}, "test-topic", cfg.ConsumerGroup, cfg.LeaseDurationMs).
		Return(map[string][]string{testTenant: {cfg.SubscriberName}}, nil)
	mockLeaseStore.EXPECT().
		RenewOwnedLeases(gomock.Any(), []string{testTenant}, "test-topic", cfg.SubscriberName, cfg.ConsumerGroup).
		Return(int64(1), nil)
	mockHeartbeatStore.EXPECT().
		HeartbeatForTenants(gomock.Any(), []string{testTenant}, "test-topic", cfg.SubscriberName, cfg.ConsumerGroup).
		Return(nil)
	mockHeartbeatStore.EXPECT().
		PurgeStaleForTenants(gomock.Any(), []string{testTenant}, "test-topic", cfg.ConsumerGroup, heartbeatPurgeAfterLeaseDurations*cfg.LeaseDurationMs).
		Return(nil)
	mockLeaseStore.EXPECT().
		PurgeStaleForTenants(gomock.Any(), []string{testTenant}, "test-topic", cfg.ConsumerGroup, leasePurgeAfterLeaseDurations*cfg.LeaseDurationMs).
		Return(nil)

	scope := tally.NewTestScope("test", nil)
	s := NewSubscriber(
		zaptest.NewLogger(t).Sugar(),
		scope,
		NewMockmessageStore(ctrl),
		NewMockoffsetStore(ctrl),
		mockLeaseStore,
		mockHeartbeatStore,
		newTestDeliveryStateStore(ctrl),
		[]string{testTenant},
	)
	sub := &subscription{
		topic:                    "test-topic",
		config:                   cfg,
		deliveryCh:               make(chan extqueue.Delivery, 1),
		workers:                  make(map[entityqueue.PartitionIdentity]*partitionWorker),
		lastDiscoveredPartitions: tenantPartitionKeys(testTenant, []string{"part-1"}),
	}
	s.observeLeaseShare(sub, testTenant, 2, 4)

	s.runLeaseTick(context.Background(), sub, time.Second, []any{logTopic, sub.topic, logLeasedBy, cfg.SubscriberName})

	snapshot := scope.Snapshot()
	owned := testGaugeValue(t, snapshot, "test.subscriber.lease.partitions_owned", leaseMetricTags(cfg, testTenant))
	cap := testGaugeValue(t, snapshot, "test.subscriber.lease.fair_share_cap", leaseMetricTags(cfg, testTenant))
	assert.Equal(t, float64(1), cap)
	assert.LessOrEqual(t, owned, cap)
	assert.Equal(t, float64(1), testGaugeValue(t, snapshot, "test.subscriber.lease.active_subscribers", leaseMetricTags(cfg, testTenant)))
}

func TestSubscriber_IdleReleaseRecordsTenant(t *testing.T) {
	tests := []struct {
		name         string
		releasedRows int64
		offsetErr    error
		wantReleased int64
	}{
		{name: "offset deleted", releasedRows: 1, wantReleased: 1},
		{name: "offset delete fails after release", releasedRows: 1, offsetErr: errors.New("delete offset failed"), wantReleased: 1},
		{name: "lease already gone", releasedRows: 0, wantReleased: 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			mockLeaseStore := NewMockpartitionLeaseStore(ctrl)
			mockOffsetStore := NewMockoffsetStore(ctrl)
			cfg := testSubscriptionConfig()
			partition := entityqueue.PartitionIdentity{Tenant: testTenant, PartitionKey: "drained"}

			mockLeaseStore.EXPECT().
				DiscoverPartitions(gomock.Any(), []string{testTenant}, "test-topic").
				Return(map[string][]string{}, nil)
			mockLeaseStore.EXPECT().
				GetLeasedPartitionsForTenants(gomock.Any(), []string{testTenant}, "test-topic", cfg.SubscriberName, cfg.ConsumerGroup).
				Return(map[string][]string{testTenant: {partition.PartitionKey}}, nil)
			mockLeaseStore.EXPECT().
				GetAllLeasesForTenants(gomock.Any(), []string{testTenant}, "test-topic", cfg.ConsumerGroup).
				Return(map[string][]leaseInfo{}, nil)
			mockLeaseStore.EXPECT().
				ReleaseLease(gomock.Any(), testTenant, "test-topic", partition.PartitionKey, cfg.SubscriberName, cfg.ConsumerGroup).
				Return(tt.releasedRows, nil)
			mockOffsetStore.EXPECT().
				DeleteOffset(gomock.Any(), testTenant, "test-topic", partition.PartitionKey, cfg.ConsumerGroup).
				Return(tt.offsetErr)

			scope := tally.NewTestScope("test", nil)
			s := NewSubscriber(
				zaptest.NewLogger(t).Sugar(),
				scope,
				NewMockmessageStore(ctrl),
				mockOffsetStore,
				mockLeaseStore,
				newTestHeartbeatStore(ctrl),
				newTestDeliveryStateStore(ctrl),
				[]string{testTenant},
			)
			workerDone := make(chan struct{})
			close(workerDone)
			sub := &subscription{
				topic:      "test-topic",
				config:     cfg,
				deliveryCh: make(chan extqueue.Delivery),
				workers: map[entityqueue.PartitionIdentity]*partitionWorker{
					partition: {cancelFunc: func() {}, done: workerDone},
				},
				drainedSince: map[entityqueue.PartitionIdentity]time.Time{partition: time.Now().Add(-time.Hour)},
			}

			require.NoError(t, s.discoverAndReconcileWorkers(context.Background(), sub, true))
			snapshot := scope.Snapshot()
			released, emitted := lookupCounter(snapshot, "test.subscriber.lease.released", map[string]string{
				logLeasedBy:      cfg.SubscriberName,
				"topic":          "test-topic",
				logTenant:        testTenant,
				logConsumerGroup: cfg.ConsumerGroup,
				logReason:        leaseReasonIdle,
			})
			assert.Equal(t, tt.wantReleased > 0, emitted)
			assert.Equal(t, tt.wantReleased, released)
			assert.Equal(t, float64(0), testGaugeValue(t, snapshot, "test.subscriber.lease.partitions_owned", leaseMetricTags(cfg, testTenant)))
			_, tracked := sub.drainedSince[partition]
			assert.Equal(t, tt.offsetErr != nil, tracked)
		})
	}
}

func TestSubscriber_ReleaseAllLeases_PerTenant(t *testing.T) {
	ctrl := gomock.NewController(t)
	mockLeaseStore := NewMockpartitionLeaseStore(ctrl)
	cfg := testSubscriptionConfig()
	tenants := []string{"tenant-a", "tenant-b"}

	mockLeaseStore.EXPECT().
		ReleaseOwnedLeases(gomock.Any(), []string{"tenant-a"}, "test-topic", cfg.SubscriberName, cfg.ConsumerGroup).
		Return(int64(2), nil)
	mockLeaseStore.EXPECT().
		ReleaseOwnedLeases(gomock.Any(), []string{"tenant-b"}, "test-topic", cfg.SubscriberName, cfg.ConsumerGroup).
		Return(int64(1), nil)

	scope := tally.NewTestScope("test", nil)
	s := NewSubscriber(
		zaptest.NewLogger(t).Sugar(), scope,
		NewMockmessageStore(ctrl), NewMockoffsetStore(ctrl),
		mockLeaseStore, NewMocksubscriberHeartbeatStore(ctrl),
		NewMockdeliveryStateStore(ctrl),
		tenants,
	)
	sub := &subscription{topic: "test-topic", config: cfg}

	require.NoError(t, s.releaseAllLeases(context.Background(), sub))
	snapshot := scope.Snapshot()
	assert.Equal(t, int64(2), testCounterValue(t, snapshot, "test.subscriber.lease.released", map[string]string{
		logLeasedBy:      cfg.SubscriberName,
		"topic":          "test-topic",
		logTenant:        "tenant-a",
		logConsumerGroup: cfg.ConsumerGroup,
		logReason:        leaseReasonShutdown,
	}))
	assert.Equal(t, int64(1), testCounterValue(t, snapshot, "test.subscriber.lease.released", map[string]string{
		logLeasedBy:      cfg.SubscriberName,
		"topic":          "test-topic",
		logTenant:        "tenant-b",
		logConsumerGroup: cfg.ConsumerGroup,
		logReason:        leaseReasonShutdown,
	}))
}

func TestSubscriber_LeaseTick_LogsOnRenewError(t *testing.T) {
	ctrl := gomock.NewController(t)
	mockLeaseStore := NewMockpartitionLeaseStore(ctrl)
	mockHeartbeatStore := NewMocksubscriberHeartbeatStore(ctrl)
	cfg := testSubscriptionConfig()
	renewErr := errors.New("renew failed")

	mockLeaseStore.EXPECT().
		GetLeasedPartitionsForTenants(gomock.Any(), []string{testTenant}, "test-topic", cfg.SubscriberName, cfg.ConsumerGroup).
		Return(map[string][]string{testTenant: {"part-1"}}, nil)
	mockHeartbeatStore.EXPECT().
		ActiveSubscribersForTenants(gomock.Any(), []string{testTenant}, "test-topic", cfg.ConsumerGroup, cfg.LeaseDurationMs).
		Return(map[string][]string{testTenant: {cfg.SubscriberName, "other"}}, nil)
	mockLeaseStore.EXPECT().
		RenewOwnedLeases(gomock.Any(), []string{testTenant}, "test-topic", cfg.SubscriberName, cfg.ConsumerGroup).
		Return(int64(0), renewErr)
	mockHeartbeatStore.EXPECT().
		HeartbeatForTenants(gomock.Any(), []string{testTenant}, "test-topic", cfg.SubscriberName, cfg.ConsumerGroup).
		Return(nil)
	mockHeartbeatStore.EXPECT().
		PurgeStaleForTenants(gomock.Any(), []string{testTenant}, "test-topic", cfg.ConsumerGroup, heartbeatPurgeAfterLeaseDurations*cfg.LeaseDurationMs).
		Return(nil)
	mockLeaseStore.EXPECT().
		PurgeStaleForTenants(gomock.Any(), []string{testTenant}, "test-topic", cfg.ConsumerGroup, leasePurgeAfterLeaseDurations*cfg.LeaseDurationMs).
		Return(nil)

	core, logs := observer.New(zap.DebugLevel)
	s := NewSubscriber(
		zap.New(core).Sugar(),
		tally.NoopScope,
		NewMockmessageStore(ctrl),
		NewMockoffsetStore(ctrl),
		mockLeaseStore,
		mockHeartbeatStore,
		newTestDeliveryStateStore(ctrl),
		[]string{testTenant},
	)
	sub := &subscription{
		topic:                    "test-topic",
		config:                   cfg,
		deliveryCh:               make(chan extqueue.Delivery, 1),
		workers:                  make(map[entityqueue.PartitionIdentity]*partitionWorker),
		lastDiscoveredPartitions: tenantPartitionKeys(testTenant, []string{"part-1"}),
	}

	s.runLeaseTick(context.Background(), sub, time.Second, []any{logTopic, sub.topic, logLeasedBy, cfg.SubscriberName})

	entries := logs.FilterMessage("lease tick").All()
	require.Len(t, entries, 1)
	assert.Equal(t, int64(1), entries[0].ContextMap()[logOwnedPartitions])
	assert.Equal(t, int64(2), entries[0].ContextMap()["active_subscribers"])
}

func TestSubscriber_LeaseTick_RenewMismatchOmitsTenant(t *testing.T) {
	ctrl := gomock.NewController(t)
	mockLeaseStore := NewMockpartitionLeaseStore(ctrl)
	mockHeartbeatStore := NewMocksubscriberHeartbeatStore(ctrl)
	cfg := testSubscriptionConfig()

	mockLeaseStore.EXPECT().
		GetLeasedPartitionsForTenants(gomock.Any(), []string{testTenant}, "test-topic", cfg.SubscriberName, cfg.ConsumerGroup).
		Return(map[string][]string{testTenant: {"part-1"}}, nil)
	mockHeartbeatStore.EXPECT().
		ActiveSubscribersForTenants(gomock.Any(), []string{testTenant}, "test-topic", cfg.ConsumerGroup, cfg.LeaseDurationMs).
		Return(map[string][]string{testTenant: {cfg.SubscriberName, "other"}}, nil)
	mockLeaseStore.EXPECT().
		RenewOwnedLeases(gomock.Any(), []string{testTenant}, "test-topic", cfg.SubscriberName, cfg.ConsumerGroup).
		Return(int64(2), nil)
	mockHeartbeatStore.EXPECT().
		HeartbeatForTenants(gomock.Any(), []string{testTenant}, "test-topic", cfg.SubscriberName, cfg.ConsumerGroup).
		Return(nil)
	mockHeartbeatStore.EXPECT().
		PurgeStaleForTenants(gomock.Any(), []string{testTenant}, "test-topic", cfg.ConsumerGroup, heartbeatPurgeAfterLeaseDurations*cfg.LeaseDurationMs).
		Return(nil)
	mockLeaseStore.EXPECT().
		PurgeStaleForTenants(gomock.Any(), []string{testTenant}, "test-topic", cfg.ConsumerGroup, leasePurgeAfterLeaseDurations*cfg.LeaseDurationMs).
		Return(nil)

	scope := tally.NewTestScope("test", nil)
	s := NewSubscriber(
		zaptest.NewLogger(t).Sugar(),
		scope,
		NewMockmessageStore(ctrl),
		NewMockoffsetStore(ctrl),
		mockLeaseStore,
		mockHeartbeatStore,
		newTestDeliveryStateStore(ctrl),
		[]string{testTenant},
	)
	sub := &subscription{
		topic:                    "test-topic",
		config:                   cfg,
		deliveryCh:               make(chan extqueue.Delivery, 1),
		workers:                  make(map[entityqueue.PartitionIdentity]*partitionWorker),
		lastDiscoveredPartitions: tenantPartitionKeys(testTenant, []string{"part-1"}),
	}

	s.runLeaseTick(context.Background(), sub, time.Second, []any{logTopic, sub.topic, logLeasedBy, cfg.SubscriberName})

	snapshot := scope.Snapshot()
	assert.Equal(t, int64(2), testCounterValue(t, snapshot, "test.subscriber.lease.renewed", map[string]string{
		logLeasedBy:      cfg.SubscriberName,
		"topic":          "test-topic",
		logConsumerGroup: cfg.ConsumerGroup,
	}))
	for _, c := range snapshot.Counters() {
		if c.Name() == "test.subscriber.lease.renewed" {
			assert.Empty(t, c.Tags()[logTenant])
		}
	}
}

func leaseMetricTags(cfg extqueue.SubscriptionConfig, tenant string) map[string]string {
	return map[string]string{
		logLeasedBy:      cfg.SubscriberName,
		"topic":          "test-topic",
		logTenant:        tenant,
		logConsumerGroup: cfg.ConsumerGroup,
	}
}

func testCounterValue(t *testing.T, snapshot tally.Snapshot, name string, tags map[string]string) int64 {
	t.Helper()
	value, found := lookupCounter(snapshot, name, tags)
	if !found {
		t.Fatalf("counter %s %+v not found", name, tags)
	}
	return value
}

func lookupCounter(snapshot tally.Snapshot, name string, tags map[string]string) (int64, bool) {
	for _, c := range snapshot.Counters() {
		if c.Name() != name || !tagsMatch(c.Tags(), tags) {
			continue
		}
		return c.Value(), true
	}
	return 0, false
}

func testGaugeValue(t *testing.T, snapshot tally.Snapshot, name string, tags map[string]string) float64 {
	t.Helper()
	for _, g := range snapshot.Gauges() {
		if g.Name() != name || !tagsMatch(g.Tags(), tags) {
			continue
		}
		return g.Value()
	}
	t.Fatalf("gauge %s %+v not found", name, tags)
	return 0
}

func tagsMatch(got, want map[string]string) bool {
	for k, v := range want {
		if got[k] != v {
			return false
		}
	}
	return true
}

func TestNextPollInterval(t *testing.T) {
	const base, ceiling = 100 * time.Millisecond, time.Second
	tests := []struct {
		name      string
		current   time.Duration
		ceiling   time.Duration
		delivered int
		want      time.Duration
	}{
		{name: "delivery resets to base", current: 800 * time.Millisecond, ceiling: ceiling, delivered: 1, want: base},
		{name: "empty poll doubles", current: base, ceiling: ceiling, want: 200 * time.Millisecond},
		{name: "empty poll stops at ceiling", current: 800 * time.Millisecond, ceiling: ceiling, want: ceiling},
		{name: "ceiling at base disables backoff", current: base, ceiling: base, want: base},
		{name: "unset ceiling disables backoff", current: base, want: base},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, nextPollInterval(tt.current, base, tt.ceiling, tt.delivered))
		})
	}
}

// The consumer abandons a delivery whose ack failed, and its redelivery is a
// new one, so a failed write must not leave the worker waiting for it forever.
func TestSQLDelivery_FailedAckStillReleasesWorker(t *testing.T) {
	ctrl := gomock.NewController(t)
	mockDeliveryState := NewMockdeliveryStateStore(ctrl)
	gomock.InOrder(
		mockDeliveryState.EXPECT().MarkAcked(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(assert.AnError).Times(2),
		mockDeliveryState.EXPECT().MarkAcked(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(nil),
	)
	s := NewSubscriber(
		zaptest.NewLogger(t).Sugar(), tally.NoopScope,
		NewMockmessageStore(ctrl), NewMockoffsetStore(ctrl), NewMockpartitionLeaseStore(ctrl),
		newTestHeartbeatStore(ctrl), mockDeliveryState, []string{testTenant},
	)
	abandoned := newDeliveryForTest(s, 1, extqueue.DLQConfig{}, extqueue.RetryConfig{})
	redelivered := newDeliveryForTest(s, 2, extqueue.DLQConfig{}, extqueue.RetryConfig{})
	redelivered.settles = abandoned.settles
	redelivered.settles.delivered()

	require.Error(t, abandoned.Ack(context.Background()))
	require.Error(t, abandoned.Ack(context.Background()))
	assert.False(t, wokeWorker(abandoned.settles), "a repeated attempt must not count as the other delivery ending")

	require.NoError(t, redelivered.Ack(context.Background()))
	assert.True(t, wokeWorker(abandoned.settles))
}

// Acking a delivery only marks delivery state, so the watermark must move
// before the fetch: otherwise rows acked since the last poll fill the batch and
// nothing new is delivered until a later poll.
func TestPartitionWorker_PollAdvancesWatermarkBeforeFetch(t *testing.T) {
	ctrl := gomock.NewController(t)
	mockMessageStore := NewMockmessageStore(ctrl)
	mockOffsetStore := NewMockoffsetStore(ctrl)
	mockDeliveryState := NewMockdeliveryStateStore(ctrl)
	s := NewSubscriber(
		zaptest.NewLogger(t).Sugar(), tally.NoopScope,
		mockMessageStore, mockOffsetStore, NewMockpartitionLeaseStore(ctrl),
		newTestHeartbeatStore(ctrl), mockDeliveryState, []string{testTenant},
	)
	cfg := testSubscriptionConfig()
	cfg.BatchSize = 2
	deliveryCh := make(chan extqueue.Delivery, 4)
	w := newTestPartitionWorker(s, &subscription{topic: "test_topic", config: cfg, deliveryCh: deliveryCh})
	row := func(offset int64) messageRow {
		return messageRow{ID: fmt.Sprintf("msg-%d", offset), Offset: offset, PartitionKey: "part-1", PublishedAt: time.Now().UnixMilli()}
	}

	mockOffsetStore.EXPECT().Initialize(gomock.Any(), testTenant, "test_topic", "part-1", cfg.ConsumerGroup).Return(nil)
	mockDeliveryState.EXPECT().GetDeliveryState(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(DeliveryState{}, false, nil).AnyTimes()
	mockDeliveryState.EXPECT().MarkDelivered(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(0, nil).AnyTimes()
	gomock.InOrder(
		mockOffsetStore.EXPECT().GetAckedOffset(gomock.Any(), testTenant, "test_topic", "part-1", cfg.ConsumerGroup).Return(int64(0), nil),
		mockMessageStore.EXPECT().GetOffsetsAbove(gomock.Any(), testTenant, "test_topic", "part-1", int64(0), watermarkAdvancementLimit).Return([]int64{1, 2, 3, 4}, nil),
		mockDeliveryState.EXPECT().AdvanceWatermark(gomock.Any(), cfg.ConsumerGroup, testTenant, "test_topic", "part-1", int64(0), []int64{1, 2, 3, 4}).Return(int64(0), nil),
		mockMessageStore.EXPECT().FetchByOffset(gomock.Any(), testTenant, "test_topic", "part-1", int64(0), 2).Return([]messageRow{row(1), row(2)}, nil),

		mockOffsetStore.EXPECT().GetAckedOffset(gomock.Any(), testTenant, "test_topic", "part-1", cfg.ConsumerGroup).Return(int64(0), nil),
		mockMessageStore.EXPECT().GetOffsetsAbove(gomock.Any(), testTenant, "test_topic", "part-1", int64(0), watermarkAdvancementLimit).Return([]int64{1, 2, 3, 4}, nil),
		mockDeliveryState.EXPECT().AdvanceWatermark(gomock.Any(), cfg.ConsumerGroup, testTenant, "test_topic", "part-1", int64(0), []int64{1, 2, 3, 4}).Return(int64(2), nil),
		mockOffsetStore.EXPECT().UpdateAckedOffset(gomock.Any(), testTenant, "test_topic", "part-1", int64(2), cfg.ConsumerGroup).Return(nil),
		mockMessageStore.EXPECT().FetchByOffset(gomock.Any(), testTenant, "test_topic", "part-1", int64(2), 2).Return([]messageRow{row(3), row(4)}, nil),
	)

	mockDeliveryState.EXPECT().MarkAcked(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(nil).AnyTimes()

	ctx := context.Background()
	for _, want := range [][]string{{"msg-1", "msg-2"}, {"msg-3", "msg-4"}} {
		delivered, err := w.pollAndDeliver(ctx)
		require.NoError(t, err)
		require.Equal(t, len(want), delivered)
		for _, id := range want {
			d := <-deliveryCh
			assert.Equal(t, id, d.Message().ID)
			require.NoError(t, d.Ack(ctx))
		}
	}
}

// Every row is fetched before it can be acked, so after a fetch that found
// nothing the next poll skips the watermark queries until rows appear again.
func TestPartitionWorker_PollSkipsWatermarkAdvanceAfterEmptyFetch(t *testing.T) {
	ctrl := gomock.NewController(t)
	mockMessageStore := NewMockmessageStore(ctrl)
	mockOffsetStore := NewMockoffsetStore(ctrl)
	mockDeliveryState := NewMockdeliveryStateStore(ctrl)
	s := NewSubscriber(
		zaptest.NewLogger(t).Sugar(), tally.NoopScope,
		mockMessageStore, mockOffsetStore, NewMockpartitionLeaseStore(ctrl),
		newTestHeartbeatStore(ctrl), mockDeliveryState, []string{testTenant},
	)
	cfg := testSubscriptionConfig()
	w := newTestPartitionWorker(s, &subscription{topic: "test_topic", config: cfg, deliveryCh: make(chan extqueue.Delivery, 1)})

	mockOffsetStore.EXPECT().Initialize(gomock.Any(), testTenant, "test_topic", "part-1", cfg.ConsumerGroup).Return(nil)
	mockOffsetStore.EXPECT().GetAckedOffset(gomock.Any(), testTenant, "test_topic", "part-1", cfg.ConsumerGroup).Return(int64(5), nil).Times(3)
	mockMessageStore.EXPECT().GetOffsetsAbove(gomock.Any(), testTenant, "test_topic", "part-1", int64(5), watermarkAdvancementLimit).Return(nil, nil).Times(1)
	mockDeliveryState.EXPECT().AdvanceWatermark(gomock.Any(), cfg.ConsumerGroup, testTenant, "test_topic", "part-1", int64(5), nil).Return(int64(5), nil).Times(1)
	mockMessageStore.EXPECT().FetchByOffset(gomock.Any(), testTenant, "test_topic", "part-1", int64(5), cfg.BatchSize).Return(nil, nil).Times(3)

	for range 3 {
		delivered, err := w.pollAndDeliver(context.Background())
		require.NoError(t, err)
		assert.Zero(t, delivered)
	}
}

// With a poll interval no test would wait out, only a wake-up can make the
// worker poll: the test sends the first, and acking the delivery it produced
// must send the second.
func TestPartitionWorker_PollsWhenLastDeliveryIsAcked(t *testing.T) {
	ctrl := gomock.NewController(t)
	mockMessageStore := NewMockmessageStore(ctrl)
	mockOffsetStore := NewMockoffsetStore(ctrl)
	s := setupSubscriberTest(t, mockMessageStore, mockOffsetStore, NewMockpartitionLeaseStore(ctrl)).(*subscriber)
	cfg := testSubscriptionConfig()
	cfg.PollIntervalMs = time.Hour.Milliseconds()
	cfg.MaxPollIntervalMs = cfg.PollIntervalMs
	sub := &subscription{
		topic:      "test_topic",
		config:     cfg,
		deliveryCh: make(chan extqueue.Delivery, 1),
		workers:    make(map[entityqueue.PartitionIdentity]*partitionWorker),
	}
	partition := entityqueue.PartitionIdentity{Tenant: testTenant, PartitionKey: "part-1"}

	polledAgain := make(chan struct{})
	mockOffsetStore.EXPECT().Initialize(gomock.Any(), testTenant, "test_topic", "part-1", cfg.ConsumerGroup).Return(nil)
	gomock.InOrder(
		mockMessageStore.EXPECT().FetchByOffset(gomock.Any(), testTenant, "test_topic", "part-1", int64(0), cfg.BatchSize).
			Return([]messageRow{{ID: "msg-1", Offset: 1, PartitionKey: "part-1", PublishedAt: time.Now().UnixMilli()}}, nil),
		mockMessageStore.EXPECT().FetchByOffset(gomock.Any(), testTenant, "test_topic", "part-1", int64(0), cfg.BatchSize).
			DoAndReturn(func(context.Context, string, string, string, int64, int) ([]messageRow, error) {
				close(polledAgain)
				return nil, nil
			}),
	)

	s.startPartitionWorker(context.Background(), sub, partition)
	sub.workers[partition].settles.wake <- struct{}{}
	require.NoError(t, (<-sub.deliveryCh).Ack(context.Background()))
	<-polledAgain

	s.stopAllWorkers(sub)
	sub.workerWg.Wait()
}
