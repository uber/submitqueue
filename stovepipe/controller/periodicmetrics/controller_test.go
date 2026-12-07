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

package periodicmetrics

import (
	"context"
	"errors"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	entityqueue "github.com/uber/submitqueue/platform/base/messagequeue"
	"github.com/uber/submitqueue/platform/consumer"
	consumermock "github.com/uber/submitqueue/platform/consumer/mock"
	queuemock "github.com/uber/submitqueue/platform/extension/messagequeue/mock"
	periodicmetricsmock "github.com/uber/submitqueue/stovepipe/controller/periodicmetrics/mock"
	stovepipemq "github.com/uber/submitqueue/stovepipe/core/messagequeue"
	"github.com/uber/submitqueue/stovepipe/core/queueconfig"
	cfgprovider "github.com/uber/submitqueue/stovepipe/extension/queueconfig"
	cfgmock "github.com/uber/submitqueue/stovepipe/extension/queueconfig/mock"
	cfgyaml "github.com/uber/submitqueue/stovepipe/extension/queueconfig/yaml"
	"go.uber.org/mock/gomock"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

const (
	_testNowMs = int64(1_700_000_000_123)
	_testQueue = "example-queue"
)

func testMetricConfigs(t *testing.T) cfgprovider.Store {
	t.Helper()
	configs, err := cfgyaml.NewStore("", []string{_testQueue})
	require.NoError(t, err)
	return configs
}

func queueHealthMetricsConfig(stages queueconfig.Stages) queueconfig.MetricsConfig {
	return stages.QueueHealthMetrics
}

func TestConfiguredMetricsTimings(t *testing.T) {
	for _, tt := range []struct {
		topic             consumer.TopicKey
		metricsConfigFor  func(queueconfig.Stages) queueconfig.MetricsConfig
		timeoutMs, holdMs int64
	}{
		{stovepipemq.TopicKeyQueueHealthMetrics, queueHealthMetricsConfig, 7, 12},
		{stovepipemq.TopicKeyOpenIssueMetrics, func(stages queueconfig.Stages) queueconfig.MetricsConfig { return stages.OpenIssueMetrics }, 11, 26},
		{stovepipemq.TopicKeySchedulingMetrics, func(stages queueconfig.Stages) queueconfig.MetricsConfig { return stages.SchedulingMetrics }, 13, 28},
	} {
		t.Run(tt.topic.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctrl := gomock.NewController(t)
				configs := cfgmock.NewMockStore(ctrl)
				cfg := queueconfig.QueueConfig{Name: _testQueue, Stages: queueconfig.DefaultStages()}
				cfg.Stages.QueueHealthMetrics = queueconfig.MetricsConfig{PeriodMs: 19, TimeoutMs: 7}
				cfg.Stages.OpenIssueMetrics = queueconfig.MetricsConfig{PeriodMs: 37, TimeoutMs: 11}
				cfg.Stages.SchedulingMetrics = queueconfig.MetricsConfig{PeriodMs: 41, TimeoutMs: 13}
				configs.EXPECT().Get(gomock.Any(), _testQueue).Return(cfg, nil)
				task := periodicmetricsmock.NewMockTask(ctrl)
				task.EXPECT().Observe(gomock.Any(), _testQueue).DoAndReturn(func(ctx context.Context, _ string) error {
					<-ctx.Done()
					return ctx.Err()
				})
				delivery := metricsDelivery(t, ctrl)
				delivery.EXPECT().Hold(tt.holdMs)
				worker := NewController(zap.NewNop().Sugar(), task, configs, tt.metricsConfigFor, tt.topic, "metrics")
				started := time.Now()
				require.NoError(t, worker.Process(t.Context(), delivery))
				require.Equal(t, time.Duration(tt.timeoutMs)*time.Millisecond, time.Since(started))
			})
		})
	}
}

func TestMetricsConfigurationFailureDoesNotObserveOrHold(t *testing.T) {
	ctrl := gomock.NewController(t)
	configs := cfgmock.NewMockStore(ctrl)
	configs.EXPECT().Get(gomock.Any(), _testQueue).Return(queueconfig.QueueConfig{}, assert.AnError)
	task := periodicmetricsmock.NewMockTask(ctrl)
	worker := NewController(zap.NewNop().Sugar(), task, configs, queueHealthMetricsConfig, stovepipemq.TopicKeyQueueHealthMetrics, "metrics")
	require.ErrorIs(t, worker.Process(t.Context(), metricsDelivery(t, ctrl)), assert.AnError)
}

func TestCollectorsUseIndependentDefaultCadences(t *testing.T) {
	for _, tt := range []struct {
		topic            consumer.TopicKey
		metricsConfigFor func(queueconfig.Stages) queueconfig.MetricsConfig
		period           time.Duration
	}{
		{stovepipemq.TopicKeyQueueHealthMetrics, queueHealthMetricsConfig, time.Minute},
		{stovepipemq.TopicKeyOpenIssueMetrics, func(stages queueconfig.Stages) queueconfig.MetricsConfig { return stages.OpenIssueMetrics }, time.Minute},
		{stovepipemq.TopicKeySchedulingMetrics, func(stages queueconfig.Stages) queueconfig.MetricsConfig { return stages.SchedulingMetrics }, time.Minute},
	} {
		t.Run(tt.topic.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctrl := gomock.NewController(t)
				task := periodicmetricsmock.NewMockTask(ctrl)
				task.EXPECT().Observe(gomock.Any(), _testQueue).Return(nil)
				delivery := metricsDelivery(t, ctrl)
				delivery.EXPECT().Hold(tt.period.Milliseconds())
				worker := NewController(zap.NewNop().Sugar(), task, testMetricConfigs(t), tt.metricsConfigFor, tt.topic, "metrics")
				require.NoError(t, worker.Process(t.Context(), delivery))
			})
		})
	}
}

func TestControllerReusesDeliveryAtMinuteCadence(t *testing.T) {
	for _, tt := range []struct {
		name           string
		elapsed        time.Duration
		observationErr error
		wantDelay      time.Duration
	}{
		{name: "success", wantDelay: time.Minute},
		{name: "slow observation", elapsed: 7 * time.Second, wantDelay: 53 * time.Second},
		{name: "failed observation", observationErr: errors.New("unavailable"), wantDelay: time.Minute},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			metricsTask := periodicmetricsmock.NewMockTask(ctrl)
			core, logs := observer.New(zap.ErrorLevel)
			worker := NewController(zap.New(core).Sugar(), metricsTask, testMetricConfigs(t), queueHealthMetricsConfig, stovepipemq.TopicKeyQueueHealthMetrics, "metrics-workers").(*controller)
			now := time.UnixMilli(_testNowMs)
			worker.now = func() time.Time { return now }
			for range 2 {
				metricsTask.EXPECT().Observe(gomock.Any(), _testQueue).DoAndReturn(func(context.Context, string) error {
					now = now.Add(tt.elapsed)
					return tt.observationErr
				})
				delivery := metricsDelivery(t, ctrl)
				delivery.EXPECT().Hold(tt.wantDelay.Milliseconds())
				require.NoError(t, worker.Process(context.Background(), delivery))
			}
			if tt.observationErr != nil {
				assert.Equal(t, 2, logs.Len())
			} else {
				assert.Zero(t, logs.Len())
			}
		})
	}
}

func TestControllerObservationTimeoutKeepsRecurringTask(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctrl := gomock.NewController(t)
		metricsTask := periodicmetricsmock.NewMockTask(ctrl)
		metricsTask.EXPECT().Observe(gomock.Any(), _testQueue).DoAndReturn(func(ctx context.Context, _ string) error {
			<-ctx.Done()
			assert.ErrorIs(t, ctx.Err(), context.DeadlineExceeded)
			return ctx.Err()
		})
		delivery := metricsDelivery(t, ctrl)
		delivery.EXPECT().Hold(int64(15_000))
		worker := NewController(zap.NewNop().Sugar(), metricsTask, testMetricConfigs(t), queueHealthMetricsConfig, stovepipemq.TopicKeyQueueHealthMetrics, "metrics-workers")
		started := time.Now()
		require.NoError(t, worker.Process(context.Background(), delivery))
		assert.Equal(t, 45*time.Second, time.Since(started))
	})
}

func TestControllerShutdownPreservesDelivery(t *testing.T) {
	ctrl := gomock.NewController(t)
	metricsTask := periodicmetricsmock.NewMockTask(ctrl)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	metricsTask.EXPECT().Observe(gomock.Any(), _testQueue).DoAndReturn(func(context.Context, string) error {
		cancel()
		return ctx.Err()
	})
	worker := NewController(zap.NewNop().Sugar(), metricsTask, testMetricConfigs(t), queueHealthMetricsConfig, stovepipemq.TopicKeyQueueHealthMetrics, "metrics-workers")
	require.ErrorIs(t, worker.Process(ctx, metricsDelivery(t, ctrl)), context.Canceled)
}

func TestControllerInstancesRunTasksIndependently(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctrl := gomock.NewController(t)
		slowTask := periodicmetricsmock.NewMockTask(ctrl)
		fastTask := periodicmetricsmock.NewMockTask(ctrl)
		slowStarted := make(chan struct{})
		slowTask.EXPECT().Observe(gomock.Any(), _testQueue).
			DoAndReturn(func(ctx context.Context, _ string) error {
				close(slowStarted)
				<-ctx.Done()
				return ctx.Err()
			})
		fastTask.EXPECT().Observe(gomock.Any(), _testQueue).Return(nil)
		slowDelivery := metricsDelivery(t, ctrl)
		slowDelivery.EXPECT().Hold(int64(15_000))
		fastDelivery := metricsDelivery(t, ctrl)
		fastDelivery.EXPECT().Hold(int64(60_000))

		slow := NewController(zap.NewNop().Sugar(), slowTask, testMetricConfigs(t), queueHealthMetricsConfig, stovepipemq.TopicKeyQueueHealthMetrics, "slow-metrics")
		fast := NewController(zap.NewNop().Sugar(), fastTask, testMetricConfigs(t), queueHealthMetricsConfig, consumer.TopicKey("other-metrics"), "fast-metrics")
		done := make(chan error)
		go func() { done <- slow.Process(context.Background(), slowDelivery) }()
		<-slowStarted

		started := time.Now()
		require.NoError(t, fast.Process(context.Background(), fastDelivery))
		assert.Zero(t, time.Since(started))
		require.NoError(t, <-done)
		assert.Equal(t, 45*time.Second, time.Since(started))
	})
}

func TestControllerRejectsInvalidPayload(t *testing.T) {
	for _, tt := range []struct {
		name    string
		payload []byte
	}{
		{name: "invalid JSON", payload: []byte("{")},
		{name: "missing queue", payload: []byte(`{}`)},
		{name: "different tenant", payload: []byte(`{"queue_name":"other"}`)},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			metricsTask := periodicmetricsmock.NewMockTask(ctrl)
			delivery := consumermock.NewMockDelivery(ctrl)
			delivery.EXPECT().Message().Return(entityqueue.Message{Tenant: _testQueue, Payload: tt.payload})
			worker := NewController(zap.NewNop().Sugar(), metricsTask, testMetricConfigs(t), queueHealthMetricsConfig, stovepipemq.TopicKeyQueueHealthMetrics, "metrics-workers")
			require.Error(t, worker.Process(context.Background(), delivery))
		})
	}
}

func TestScheduleSharesTaskIdentityAcrossReplicas(t *testing.T) {
	ctrl := gomock.NewController(t)
	queue := queuemock.NewMockQueue(ctrl)
	publisher := queuemock.NewMockPublisher(ctrl)
	queue.EXPECT().Publisher().Return(publisher).Times(3)
	var messages []entityqueue.Message
	publisher.EXPECT().Publish(gomock.Any(), "queuehealthmetrics", gomock.Any()).DoAndReturn(func(_ context.Context, _ string, message entityqueue.Message) error {
		messages = append(messages, message)
		return nil
	}).Times(3)
	longQueue := strings.Repeat("q", 255)
	for _, name := range []string{longQueue, longQueue, _testQueue} {
		registry, err := consumer.NewTopicRegistry([]consumer.TopicConfig{{Key: stovepipemq.TopicKeyQueueHealthMetrics, Name: "queuehealthmetrics", Queue: queue}})
		require.NoError(t, err)
		require.NoError(t, Schedule(context.Background(), registry, stovepipemq.TopicKeyQueueHealthMetrics, name))
	}
	assert.Equal(t, messages[0].ID, messages[1].ID)
	assert.Equal(t, messages[0].PartitionKey, messages[1].PartitionKey)
	assert.Equal(t, messages[0].Tenant, messages[1].Tenant)
	assert.NotEqual(t, messages[0].Tenant, messages[2].Tenant)
	for _, message := range messages {
		assert.Equal(t, "queuehealthmetrics", message.ID)
		assert.LessOrEqual(t, len(message.ID), 255)
		request := &stovepipemq.PeriodicMetrics{}
		require.NoError(t, stovepipemq.Unmarshal(message.Payload, request))
		assert.Equal(t, message.Tenant, message.PartitionKey)
		assert.Equal(t, message.Tenant, request.GetQueueName())
	}
}

func TestSchedulePublicationFailure(t *testing.T) {
	ctrl := gomock.NewController(t)
	queue := queuemock.NewMockQueue(ctrl)
	publisher := queuemock.NewMockPublisher(ctrl)
	queue.EXPECT().Publisher().Return(publisher)
	publishErr := errors.New("unavailable")
	publisher.EXPECT().Publish(gomock.Any(), "queuehealthmetrics", gomock.Any()).Return(publishErr)
	registry, err := consumer.NewTopicRegistry([]consumer.TopicConfig{{Key: stovepipemq.TopicKeyQueueHealthMetrics, Name: "queuehealthmetrics", Queue: queue}})
	require.NoError(t, err)
	require.ErrorIs(t, Schedule(context.Background(), registry, stovepipemq.TopicKeyQueueHealthMetrics, _testQueue), publishErr)
	require.Error(t, Schedule(context.Background(), registry, stovepipemq.TopicKeyQueueHealthMetrics, ""))
}

func metricsDelivery(t *testing.T, ctrl *gomock.Controller) *consumermock.MockDelivery {
	t.Helper()
	payload, err := stovepipemq.Marshal(&stovepipemq.PeriodicMetrics{QueueName: _testQueue})
	require.NoError(t, err)
	delivery := consumermock.NewMockDelivery(ctrl)
	delivery.EXPECT().Message().Return(entityqueue.Message{Tenant: _testQueue, PartitionKey: _testQueue, Payload: payload})
	return delivery
}

func TestScheduleUsesIndependentTopicsAndTaskIdentities(t *testing.T) {
	ctrl := gomock.NewController(t)
	queue := queuemock.NewMockQueue(ctrl)
	publisher := queuemock.NewMockPublisher(ctrl)
	queue.EXPECT().Publisher().Return(publisher).Times(2)
	published := make(map[string]entityqueue.Message)
	publisher.EXPECT().Publish(gomock.Any(), gomock.Any(), gomock.Any()).
		DoAndReturn(func(_ context.Context, topic string, message entityqueue.Message) error {
			published[topic] = message
			return nil
		}).Times(2)
	registry, err := consumer.NewTopicRegistry([]consumer.TopicConfig{
		{Key: stovepipemq.TopicKeyQueueHealthMetrics, Name: "queuehealthmetrics", Queue: queue},
		{Key: stovepipemq.TopicKeyOpenIssueMetrics, Name: "openissuemetrics", Queue: queue},
	})
	require.NoError(t, err)
	for _, key := range []consumer.TopicKey{stovepipemq.TopicKeyQueueHealthMetrics, stovepipemq.TopicKeyOpenIssueMetrics} {
		require.NoError(t, Schedule(context.Background(), registry, key, _testQueue))
	}
	require.Len(t, published, 2)
	assert.NotEqual(t, published["queuehealthmetrics"].ID, published["openissuemetrics"].ID)
	for _, message := range published {
		assert.Equal(t, _testQueue, message.PartitionKey)
		assert.Equal(t, _testQueue, message.Tenant)
	}
}
