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

package main

import (
	"context"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/uber-go/tally"
	basehook "github.com/uber/submitqueue/api/base/hook"
	entityqueue "github.com/uber/submitqueue/platform/base/messagequeue"
	"github.com/uber/submitqueue/platform/consumer"
	consumermock "github.com/uber/submitqueue/platform/consumer/mock"
	"github.com/uber/submitqueue/platform/extension/consumergate"
	consumergatemock "github.com/uber/submitqueue/platform/extension/consumergate/mock"
	consumergatenoop "github.com/uber/submitqueue/platform/extension/consumergate/noop"
	extqueue "github.com/uber/submitqueue/platform/extension/messagequeue"
	queuemock "github.com/uber/submitqueue/platform/extension/messagequeue/mock"
	"github.com/uber/submitqueue/stovepipe/controller/dlq"
	stovepipemq "github.com/uber/submitqueue/stovepipe/core/messagequeue"
	"github.com/uber/submitqueue/stovepipe/core/queueconfig"
	"github.com/uber/submitqueue/stovepipe/core/requestlog"
	"github.com/uber/submitqueue/stovepipe/entity"
	buildissuenoop "github.com/uber/submitqueue/stovepipe/extension/buildissue/noop"
	"github.com/uber/submitqueue/stovepipe/extension/buildrunner"
	buildrunnermock "github.com/uber/submitqueue/stovepipe/extension/buildrunner/mock"
	queueconfigprovider "github.com/uber/submitqueue/stovepipe/extension/queueconfig"
	queueconfigmock "github.com/uber/submitqueue/stovepipe/extension/queueconfig/mock"
	queueconfigyaml "github.com/uber/submitqueue/stovepipe/extension/queueconfig/yaml"
	"github.com/uber/submitqueue/stovepipe/extension/sourcecontrol"
	sourcecontrolmock "github.com/uber/submitqueue/stovepipe/extension/sourcecontrol/mock"
	"github.com/uber/submitqueue/stovepipe/extension/storage"
	storagemock "github.com/uber/submitqueue/stovepipe/extension/storage/mock"
	"go.uber.org/mock/gomock"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest"
	"go.uber.org/zap/zaptest/observer"
	"google.golang.org/protobuf/proto"
)

func testQueueConfigs(t *testing.T) queueconfigprovider.Store {
	t.Helper()

	configs, err := queueconfigyaml.NewStore("", []string{"monorepo/main"})
	require.NoError(t, err)

	return configs
}

// registeredControllers runs the host's registration exactly as run() does and
// returns the registry it registers against, the primary controllers, and the
// DLQ controllers.
func registeredControllers(t *testing.T) (consumer.TopicRegistry, []consumer.Controller, []consumer.Controller) {
	t.Helper()
	return registeredControllersWithConfig(t, testQueueConfigs(t))
}

func registeredControllersWithConfig(t *testing.T, configs queueconfigprovider.Store) (consumer.TopicRegistry, []consumer.Controller, []consumer.Controller) {
	t.Helper()

	registry, err := newTopicRegistry(nil, "subscriber")
	require.NoError(t, err)

	logger := zaptest.NewLogger(t).Sugar()
	store := storageFactory{}
	var primaryControllers, deadLetterControllers []consumer.Controller
	primary := consumermock.NewMockConsumer(gomock.NewController(t))
	primary.EXPECT().Register(gomock.Any()).DoAndReturn(func(controller consumer.Controller) error {
		primaryControllers = append(primaryControllers, controller)
		return nil
	}).AnyTimes()
	primary.EXPECT().Start(gomock.Any()).Return(nil).AnyTimes()
	primary.EXPECT().Stop(gomock.Any()).Return(nil).AnyTimes()

	deadLetter := consumermock.NewMockConsumer(gomock.NewController(t))
	deadLetter.EXPECT().Register(gomock.Any()).DoAndReturn(func(controller consumer.Controller) error {
		deadLetterControllers = append(deadLetterControllers, controller)
		return nil
	}).AnyTimes()
	deadLetter.EXPECT().Start(gomock.Any()).Return(nil).AnyTimes()
	deadLetter.EXPECT().Stop(gomock.Any()).Return(nil).AnyTimes()

	_, err = registerPrimaryControllers(
		primary,
		logger,
		tally.NoopScope,
		store,
		configs,
		registry,
		&fakeSourceControlFactory{},
		fakeBuildRunnerFactory{},
		hookResolver{},
		buildissuenoop.New(),
		noopRepairExecutorFactory{},
		consumergatenoop.New(),
	)
	require.NoError(t, err)

	_, err = registerDLQControllers(deadLetter, logger, tally.NoopScope, store, registry, noopRepairExecutorFactory{})
	require.NoError(t, err)

	return registry, primaryControllers, deadLetterControllers
}

func topicKeys(controllers []consumer.Controller) []consumer.TopicKey {
	keys := make([]consumer.TopicKey, 0, len(controllers))
	for _, c := range controllers {
		keys = append(keys, c.TopicKey())
	}
	return keys
}

func TestEveryRegisteredControllerResolvesInTheTopicRegistry(t *testing.T) {
	registry, primary, deadLetter := registeredControllers(t)

	for _, c := range append(primary, deadLetter...) {
		t.Run(c.Name(), func(t *testing.T) {
			_, ok := registry.TopicName(c.TopicKey())
			assert.True(t, ok, "no topic name registered for the key the controller subscribes to")

			_, ok = registry.SubscriptionConfig(c.TopicKey(), c.ConsumerGroup())
			assert.True(t, ok, "no subscription registered for the controller's consumer group")
		})
	}
}

func TestTrackingRegistration(t *testing.T) {
	registry, primary, deadLetter := registeredControllers(t)
	for _, tracking := range []struct {
		key   consumer.TopicKey
		topic string
		group string
	}{
		{stovepipemq.TopicKeyIssueTrack, "issuetrack", "stovepipe-issuetrack"},
		{stovepipemq.TopicKeyProjectTrack, "projecttrack", "stovepipe-projecttrack"},
	} {
		t.Run(tracking.topic, func(t *testing.T) {
			name, ok := registry.TopicName(tracking.key)
			require.True(t, ok)
			assert.Equal(t, tracking.topic, name)
			assert.Contains(t, topicKeys(primary), tracking.key)
			assert.Contains(t, topicKeys(deadLetter), dlq.TopicKey(tracking.key))

			dlqName, ok := registry.TopicName(dlq.TopicKey(tracking.key))
			require.True(t, ok)
			assert.Equal(t, tracking.topic+"_dlq", dlqName)

			cfg, ok := registry.SubscriptionConfig(tracking.key, tracking.group)
			require.True(t, ok)
			assert.Equal(t, 1, cfg.BatchSize)
			assert.True(t, cfg.DLQ.Enabled)
			assert.Equal(t, "_dlq", cfg.DLQ.TopicSuffix)
		})
	}
}

func TestValidationStagesHaveRecovery(t *testing.T) {
	_, primary, deadLetter := registeredControllers(t)
	recoveryKeys := topicKeys(deadLetter)
	for _, controller := range primary {
		switch controller.TopicKey() {
		case stovepipemq.TopicKeyQueueHealthMetrics, stovepipemq.TopicKeyOpenIssueMetrics, stovepipemq.TopicKeySchedulingMetrics, stovepipemq.TopicKeyBrokenProjectMetrics, stovepipemq.TopicKeyGreenProjectIndex:
			continue
		}
		t.Run(controller.Name(), func(t *testing.T) {
			assert.Contains(t, recoveryKeys, dlq.TopicKey(controller.TopicKey()))
		})
	}
}

func TestMetricsWorkersShareRecurringTask(t *testing.T) {
	registry, primary, _ := registeredControllers(t)
	otherRegistry, err := newTopicRegistry(nil, "other-worker")
	require.NoError(t, err)
	for _, key := range []consumer.TopicKey{
		stovepipemq.TopicKeyQueueHealthMetrics,
		stovepipemq.TopicKeyOpenIssueMetrics,
		stovepipemq.TopicKeySchedulingMetrics,
		stovepipemq.TopicKeyBrokenProjectMetrics,
	} {
		t.Run(key.String(), func(t *testing.T) {
			assert.Contains(t, topicKeys(primary), key)
			name, ok := registry.TopicName(key)
			require.True(t, ok)
			assert.Equal(t, key.String(), name)

			group := "stovepipe-" + key.String()
			first, ok := registry.SubscriptionConfig(key, group)
			require.True(t, ok)
			second, ok := otherRegistry.SubscriptionConfig(key, group)
			require.True(t, ok)
			assert.Equal(t, first.ConsumerGroup, second.ConsumerGroup)
			assert.NotEqual(t, first.SubscriberName, second.SubscriberName)
			assert.Zero(t, first.Retry.MaxAttempts)
			assert.False(t, first.DLQ.Enabled)
			assert.Equal(t, 1, first.BatchSize)
		})
	}
}

func TestRegisteredSchedulingMetricsCollectsSnapshot(t *testing.T) {
	const queueName = "monorepo/main"

	for _, paused := range []bool{false, true} {
		name := "running build"
		if paused {
			name = "paused dispatch"
		}

		t.Run(name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			stores := storagemock.NewMockFactory(ctrl)
			store := storagemock.NewMockStorage(ctrl)
			queues := storagemock.NewMockQueueStore(ctrl)
			activeRequests := storagemock.NewMockActiveRequestStore(ctrl)
			requests := storagemock.NewMockRequestStore(ctrl)
			history := storagemock.NewMockRequestLogStore(ctrl)
			configs := queueconfigmock.NewMockStore(ctrl)
			sourceControls := sourcecontrolmock.NewMockFactory(ctrl)
			sourceControl := sourcecontrolmock.NewMockSourceControl(ctrl)
			buildRunners := buildrunnermock.NewMockFactory(ctrl)
			executionGate := consumergatemock.NewMockGate(ctrl)
			gateEntry := consumergatemock.NewMockEntry(ctrl)

			stores.EXPECT().For(storage.Config{QueueName: queueName}).Return(store, nil)
			store.EXPECT().GetQueueStore().Return(queues)
			queues.EXPECT().Get(gomock.Any(), queueName).Return(entity.Queue{
				Name:            queueName,
				LatestRequestID: "2",
				InFlightCount:   1,
				Version:         1,
			}, nil)

			store.EXPECT().GetActiveRequestStore().Return(activeRequests)
			activeRequests.EXPECT().List(gomock.Any(), "", gomock.Any()).Return([]string{"1", "2"}, nil)
			store.EXPECT().GetRequestStore().Return(requests).Times(2)
			request := entity.Request{
				ID:    "1",
				Queue: queueName,
				URI:   "head",
				State: entity.RequestStateProcessing,
			}
			if !paused {
				request.BuildID = "build-1"
			}
			requests.EXPECT().Get(gomock.Any(), "1").Return(request, nil)
			requests.EXPECT().Get(gomock.Any(), "2").Return(entity.Request{
				ID:    "2",
				Queue: queueName,
				URI:   "head",
				State: entity.RequestStateAccepted,
			}, nil)

			stages := queueconfig.DefaultStages()
			stages.Process.MaxConcurrent = 2
			configs.EXPECT().Get(gomock.Any(), queueName).Return(queueconfig.QueueConfig{
				Name:   queueName,
				Stages: stages,
			}, nil).Times(2)
			sourceControls.EXPECT().For(sourcecontrol.Config{QueueName: queueName}).Return(sourceControl, nil)
			sourceControl.EXPECT().Latest(gomock.Any()).Return("head", nil)

			observedAtMs := time.Now().Add(-time.Minute).UnixMilli()
			admission := requestlog.NewRequestEventLog(request, entity.RequestEventAdmitted, request.ID, nil)
			admission.TimestampMs = observedAtMs
			history.EXPECT().Get(gomock.Any(), request.ID, admission.ID).Return(admission, nil)

			if !paused {
				trigger := requestlog.NewRequestEventLog(request, entity.RequestEventBuildTriggered, request.BuildID,
					map[string]string{requestlog.MetadataKeyBuildID: request.BuildID})
				trigger.TimestampMs = observedAtMs
				history.EXPECT().Get(gomock.Any(), request.ID, trigger.ID).Return(trigger, nil)

				builds := storagemock.NewMockBuildStore(ctrl)
				runner := buildrunnermock.NewMockBuildRunner(ctrl)
				store.EXPECT().GetBuildStore().Return(builds)
				builds.EXPECT().Get(gomock.Any(), "build-1").Return(entity.Build{
					ID:        "build-1",
					RequestID: "1",
					Status:    entity.BuildStatusRunning,
				}, nil)
				buildRunners.EXPECT().For(buildrunner.Config{QueueName: queueName}).Return(runner, nil)
				runner.EXPECT().Status(gomock.Any(), entity.BuildID{ID: "build-1"}).
					Return(entity.BuildStatusRunning, nil, nil)
			}
			store.EXPECT().GetRequestLogStore().Return(history)

			registry, err := newTopicRegistry(nil, "subscriber")
			require.NoError(t, err)

			var schedulingController consumer.Controller
			var processGroup, buildGroup string
			primary := consumermock.NewMockConsumer(ctrl)
			primary.EXPECT().Register(gomock.Any()).DoAndReturn(func(controller consumer.Controller) error {
				switch controller.TopicKey() {
				case stovepipemq.TopicKeySchedulingMetrics:
					schedulingController = controller
				case stovepipemq.TopicKeyProcess:
					processGroup = controller.ConsumerGroup()
				case stovepipemq.TopicKeyBuild:
					buildGroup = controller.ConsumerGroup()
				}
				return nil
			}).AnyTimes()

			scope := tally.NewTestScope("stovepipe", nil)
			_, err = registerPrimaryControllers(
				primary, zaptest.NewLogger(t).Sugar(), scope, stores,
				configs, registry, sourceControls, buildRunners,
				hookResolver{}, buildissuenoop.New(), noopRepairExecutorFactory{}, executionGate,
			)
			require.NoError(t, err)
			require.NotNil(t, schedulingController)
			require.NotEmpty(t, processGroup)
			require.NotEmpty(t, buildGroup)

			executionGate.EXPECT().Enter(gomock.Any(), consumergate.Key{
				ConsumerGroup: processGroup,
				Partition:     entityqueue.PartitionIdentity{Tenant: queueName, PartitionKey: queueName},
			}).Return(gateEntry, nil)
			gateEntry.EXPECT().Blocked().Return(paused)
			if paused {
				executionGate.EXPECT().Enter(gomock.Any(), consumergate.Key{
					ConsumerGroup: buildGroup,
					Partition:     entityqueue.PartitionIdentity{Tenant: queueName, PartitionKey: "1"},
				}).Return(gateEntry, nil)
				gateEntry.EXPECT().Blocked().Return(true)
			}

			payload, err := stovepipemq.Marshal(&stovepipemq.PeriodicMetrics{QueueName: queueName})
			require.NoError(t, err)
			delivery := consumermock.NewMockDelivery(ctrl)
			delivery.EXPECT().Message().Return(entityqueue.Message{
				ID:           "schedulingmetrics",
				Tenant:       queueName,
				PartitionKey: queueName,
				Payload:      payload,
			})
			delivery.EXPECT().Hold(gomock.Any())
			require.NoError(t, schedulingController.Process(context.Background(), delivery))

			gauges := scope.Snapshot().Gauges()
			gaugeValue := func(name string) float64 {
				t.Helper()

				gauge := gauges["stovepipe.schedulingmetrics."+name+"+queue="+queueName]
				require.NotNil(t, gauge, name)

				return gauge.Value()
			}

			assert.Equal(t, float64(1), gaugeValue("snapshot_valid"))
			assert.Equal(t, float64(2), gaugeValue("concurrency_limit"))
			assert.Equal(t, float64(1), gaugeValue("in_flight_requests"))

			assert.Equal(t, float64(1), gaugeValue("pending_requests"))
			assert.Equal(t, float64(1), gaugeValue("processing_requests"))
			assert.Zero(t, gaugeValue("queued_builds"))
			assert.Zero(t, gaugeValue("oldest_pending_dispatch_timestamp_seconds"))

			if paused {
				assert.Equal(t, float64(1), gaugeValue("process_paused"))
				assert.Zero(t, gaugeValue("running_builds"))
				assert.Zero(t, gaugeValue("oldest_active_build_timestamp_seconds"))
			} else {
				assert.Zero(t, gaugeValue("process_paused"))
				assert.Equal(t, float64(1), gaugeValue("running_builds"))
				assert.Equal(t, float64(observedAtMs)/1000, gaugeValue("oldest_active_build_timestamp_seconds"))
			}
		})
	}
}

func TestSeedPeriodicMetricsReturnsWhenQueuePublishStalls(t *testing.T) {
	topics := []string{"queuehealthmetrics", "openissuemetrics", "schedulingmetrics", "brokenprojectmetrics"}

	for topicIndex, topic := range topics {
		t.Run(topic, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctrl := gomock.NewController(t)
				queue := queuemock.NewMockQueue(ctrl)
				publisher := queuemock.NewMockPublisher(ctrl)
				for _, previousTopic := range topics[:topicIndex] {
					publisher.EXPECT().Publish(gomock.Any(), previousTopic, gomock.Any()).Return(nil)
				}
				queue.EXPECT().Publisher().Return(publisher).Times(topicIndex + 1)
				publisher.EXPECT().Publish(gomock.Any(), topic, gomock.Any()).
					DoAndReturn(func(ctx context.Context, _ string, _ entityqueue.Message) error {
						<-ctx.Done()
						return ctx.Err()
					})
				registry, err := newTopicRegistry(queue, "subscriber")
				require.NoError(t, err)
				require.ErrorIs(t, seedPeriodicMetrics(context.Background(), registry, []string{"monorepo/main"}), context.DeadlineExceeded)
			})
		})
	}
}

func TestFixRegistration(t *testing.T) {
	registry, primary, deadLetter := registeredControllers(t)
	name, ok := registry.TopicName(stovepipemq.TopicKeyFix)
	require.True(t, ok)
	assert.Equal(t, "fix", name)
	assert.Contains(t, topicKeys(primary), stovepipemq.TopicKeyFix)
	assert.Contains(t, topicKeys(deadLetter), dlq.TopicKey(stovepipemq.TopicKeyFix))
}

func TestRegisteredFixControllerRetainsPerExecutorDisposition(t *testing.T) {
	const queueName = "validation/main"
	const buildID = "build/1"
	ctrl := gomock.NewController(t)
	stores := storagemock.NewMockFactory(ctrl)
	store := storagemock.NewMockStorage(ctrl)
	observations := storagemock.NewMockBuildIssueStore(ctrl)
	issues := storagemock.NewMockIssueStateStore(ctrl)
	stores.EXPECT().For(storage.Config{QueueName: queueName}).Return(store, nil).AnyTimes()
	store.EXPECT().GetBuildIssueStore().Return(observations).AnyTimes()
	store.EXPECT().GetIssueStateStore().Return(issues).AnyTimes()

	builds := storagemock.NewMockBuildStore(ctrl)
	requests := storagemock.NewMockRequestStore(ctrl)
	history := storagemock.NewMockRequestLogStore(ctrl)
	store.EXPECT().GetBuildStore().Return(builds).AnyTimes()
	store.EXPECT().GetRequestStore().Return(requests).AnyTimes()
	store.EXPECT().GetRequestLogStore().Return(history).AnyTimes()
	fixes := storagemock.NewMockFixSummaryStore(ctrl)
	store.EXPECT().GetFixSummaryStore().Return(fixes).Times(2)
	var summary entity.FixSummary
	gomock.InOrder(
		fixes.EXPECT().Get(gomock.Any(), "1", "noop", "noop/"+buildID).Return(entity.FixSummary{}, storage.ErrNotFound),
		fixes.EXPECT().Create(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, value entity.FixSummary) error {
			summary = value
			return nil
		}),
		fixes.EXPECT().Get(gomock.Any(), "1", "noop", "noop/"+buildID).DoAndReturn(func(context.Context, string, string, string) (entity.FixSummary, error) {
			return summary, nil
		}),
	)
	builds.EXPECT().Get(gomock.Any(), buildID).Return(entity.Build{ID: buildID, RequestID: "1"}, nil).AnyTimes()
	requests.EXPECT().Get(gomock.Any(), "1").Return(entity.Request{ID: "1", Queue: queueName}, nil).AnyTimes()
	retained := make(map[string]entity.RequestLog)
	history.EXPECT().Create(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, log entity.RequestLog) error {
		if _, exists := retained[log.ID]; exists {
			return storage.ErrAlreadyExists
		}
		retained[log.ID] = log
		return nil
	}).Times(2)
	history.EXPECT().Get(gomock.Any(), "1", gomock.Any()).DoAndReturn(func(_ context.Context, _, id string) (entity.RequestLog, error) {
		require.Contains(t, retained, id)
		return retained[id], nil
	}).Times(3)

	observation := entity.BuildIssue{TaskID: "test", UnitID: "unit", Version: 1}
	observations.EXPECT().List(gomock.Any(), buildID, gomock.Any()).DoAndReturn(
		func(_ context.Context, _ string, bounds storage.BuildIssueRange) ([]entity.BuildIssue, error) {
			if bounds.After.TaskID != "" {
				return nil, nil
			}
			return []entity.BuildIssue{observation}, nil
		}).AnyTimes()
	issues.EXPECT().Get(gomock.Any(), observation.TaskID, observation.UnitID).Return(entity.IssueState{
		TaskID: observation.TaskID, UnitID: observation.UnitID, Status: entity.IssueStatusOpen,
		FirstSeenBuildID: buildID, LastProcessedBuildID: buildID, LastChangedBuildID: buildID,
		ChangedAtMs: 1000, Version: 1,
	}, nil).AnyTimes()
	repairs := storagemock.NewMockIssueRepairStore(ctrl)
	availability := storagemock.NewMockFixReportStore(ctrl)
	store.EXPECT().GetFixReportStore().Return(availability).AnyTimes()
	availability.EXPECT().AssociateRequest(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	availability.EXPECT().GetTrackingState(gomock.Any(), gomock.Any(), gomock.Any()).Return(entity.FixTrackingState{}, storage.ErrNotFound).AnyTimes()
	store.EXPECT().GetIssueRepairStore().Return(repairs).AnyTimes()
	var repair entity.IssueRepair
	repairs.EXPECT().Get(gomock.Any(), gomock.Any(), "noop").DoAndReturn(func(context.Context, entity.OpenIssue, string) (entity.IssueRepair, error) {
		if repair.Version == 0 {
			return entity.IssueRepair{}, storage.ErrNotFound
		}
		return repair, nil
	}).Times(3)
	repairs.EXPECT().Create(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, value entity.IssueRepair) error { repair = value; return nil })
	repairs.EXPECT().Update(gomock.Any(), gomock.Any(), int32(1), int32(2)).DoAndReturn(func(_ context.Context, value entity.IssueRepair, _, newVersion int32) error {
		require.Empty(t, repair.FixID)
		repair = value
		repair.Version = newVersion
		return nil
	})

	publisher := queuemock.NewMockPublisher(ctrl)
	var hookAttempts []entityqueue.Message
	publisher.EXPECT().Publish(gomock.Any(), "stovepipe-hook", gomock.Any()).DoAndReturn(func(_ context.Context, _ string, message entityqueue.Message) error {
		require.NotEmpty(t, repair.FixID)
		require.NotEmpty(t, retained)
		require.Equal(t, queueName, message.Tenant)
		hookAttempts = append(hookAttempts, message)
		return nil
	}).Times(2)
	queue := queuemock.NewMockQueue(ctrl)
	queue.EXPECT().Publisher().Return(publisher).AnyTimes()
	registry, err := newTopicRegistry(queue, "subscriber")
	require.NoError(t, err)
	var primaryControllers []consumer.Controller
	primary := consumermock.NewMockConsumer(gomock.NewController(t))
	primary.EXPECT().Register(gomock.Any()).DoAndReturn(func(controller consumer.Controller) error {
		primaryControllers = append(primaryControllers, controller)
		return nil
	}).AnyTimes()
	primary.EXPECT().Start(gomock.Any()).Return(nil).AnyTimes()
	primary.EXPECT().Stop(gomock.Any()).Return(nil).AnyTimes()
	_, err = registerPrimaryControllers(primary, zaptest.NewLogger(t).Sugar(), tally.NoopScope, stores,
		testQueueConfigs(t), registry, &fakeSourceControlFactory{}, fakeBuildRunnerFactory{},
		hookResolver{}, buildissuenoop.New(), noopRepairExecutorFactory{}, consumergatenoop.New())
	require.NoError(t, err)
	var fixController consumer.Controller
	for _, controller := range primaryControllers {
		if controller.TopicKey() == stovepipemq.TopicKeyFix {
			fixController = controller
			break
		}
	}
	require.NotNil(t, fixController)

	payload, err := stovepipemq.Marshal(&stovepipemq.FixRequest{Id: buildID, QueueName: queueName})
	require.NoError(t, err)
	for _, pass := range []string{"pass/1", "pass/2"} {
		message := entityqueue.NewMessage(buildID+"/"+pass, payload, buildID, nil)
		message.Tenant = queueName
		delivery := consumermock.NewMockDelivery(ctrl)
		delivery.EXPECT().Message().Return(message)
		require.NoError(t, fixController.Process(context.Background(), delivery))
	}
	require.Len(t, retained, 1)
	for _, log := range retained {
		require.Equal(t, "noop/"+buildID, log.Metadata[requestlog.MetadataKeyFixID])
	}
	require.Len(t, hookAttempts, 2)
	require.Equal(t, hookAttempts[0].ID, hookAttempts[1].ID)
	require.Equal(t, hookAttempts[0].Payload, hookAttempts[1].Payload)
}

func TestRegisteredFixTrackingDLQRepairsHistoryWithoutHooks(t *testing.T) {
	const queueName, executorID, fixID, requestID = "validation/main", "repair", "1", "2"
	const link = "https://example.org/pull/3"
	ctrl := gomock.NewController(t)
	stores := storagemock.NewMockFactory(ctrl)
	store := storagemock.NewMockStorage(ctrl)
	reports := storagemock.NewMockFixReportStore(ctrl)
	history := storagemock.NewMockRequestLogStore(ctrl)
	stores.EXPECT().For(storage.Config{QueueName: queueName}).Return(store, nil)
	store.EXPECT().GetFixReportStore().Return(reports).AnyTimes()
	store.EXPECT().GetRequestLogStore().Return(history).Times(2)
	reports.EXPECT().GetTrackingState(gomock.Any(), executorID, fixID).Return(entity.FixTrackingState{
		Reports:      map[string]entity.FixReportProgress{"": {FixObservation: entity.FixObservation{State: entity.FixStateSucceeded}}},
		Availability: map[string]entity.FixAvailability{link: {}},
	}, nil)
	reports.EXPECT().ListRequests(gomock.Any(), executorID, fixID, "", gomock.Any()).Return([]string{requestID}, nil)
	var retained []entity.RequestLog
	history.EXPECT().Create(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, log entity.RequestLog) error {
		retained = append(retained, log)
		return nil
	}).Times(2)
	fixes := storagemock.NewMockFixSummaryStore(ctrl)
	store.EXPECT().GetFixSummaryStore().Return(fixes).Times(2)
	var summary entity.FixSummary
	gomock.InOrder(
		fixes.EXPECT().Get(gomock.Any(), requestID, executorID, fixID).Return(entity.FixSummary{}, storage.ErrNotFound),
		fixes.EXPECT().Create(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, value entity.FixSummary) error {
			summary = value
			return nil
		}),
		fixes.EXPECT().Get(gomock.Any(), requestID, executorID, fixID).DoAndReturn(func(context.Context, string, string, string) (entity.FixSummary, error) {
			return summary, nil
		}),
		fixes.EXPECT().Update(gomock.Any(), gomock.Any(), int32(1), int32(2)).Return(nil),
	)

	// Register a hook topic but do not permit any publisher calls during recovery.
	registry, err := newTopicRegistry(queuemock.NewMockQueue(ctrl), "subscriber")
	require.NoError(t, err)
	deadLetter := consumermock.NewMockConsumer(ctrl)
	var worker consumer.Controller
	deadLetter.EXPECT().Register(gomock.Any()).DoAndReturn(func(c consumer.Controller) error {
		if c.TopicKey() == dlq.TopicKey(stovepipemq.TopicKeyFixTrack) {
			worker = c
		}
		return nil
	}).AnyTimes()
	_, err = registerDLQControllers(deadLetter, zaptest.NewLogger(t).Sugar(), tally.NoopScope, stores, registry, noopRepairExecutorFactory{})
	require.NoError(t, err)
	require.NotNil(t, worker)
	payload, err := stovepipemq.Marshal(&stovepipemq.FixTrack{QueueName: queueName, ExecutorId: executorID, FixId: fixID})
	require.NoError(t, err)
	delivery := consumermock.NewMockDelivery(ctrl)
	delivery.EXPECT().Message().Return(entityqueue.Message{Tenant: queueName, Payload: payload})
	require.NoError(t, worker.Process(t.Context(), delivery))
	require.Len(t, retained, 2)
	require.Equal(t, requestID, retained[0].RequestID)
	require.Equal(t, entity.RequestEventFixDispatched, retained[0].Event)
	require.Equal(t, entity.RequestEventFixAvailable, retained[1].Event)
	require.Equal(t, link, retained[1].Metadata[requestlog.MetadataKeyChangeURL])
}

func TestHookStage(t *testing.T) {
	registry, primary, deadLetter := registeredControllers(t)

	t.Run("hook events are consumed", func(t *testing.T) {
		assert.Contains(t, topicKeys(primary), basehook.TopicKeyHook)
	})

	t.Run("hook events that exhaust their retries are consumed", func(t *testing.T) {
		assert.Contains(t, topicKeys(deadLetter), dlq.TopicKey(basehook.TopicKeyHook))
	})

	// The key is shared across domains, so an unqualified name would collide with
	// another domain's hook topic on a queue backend the two share.
	t.Run("the hook topics are named for this domain", func(t *testing.T) {
		for _, key := range []consumer.TopicKey{basehook.TopicKeyHook, dlq.TopicKey(basehook.TopicKeyHook)} {
			name, ok := registry.TopicName(key)
			require.True(t, ok)
			assert.True(t, strings.HasPrefix(name, "stovepipe-"), "topic %q is not domain-qualified", name)
		}
	})
}

func TestPipelineSubscriptionRetryPolicies(t *testing.T) {
	registry, err := newTopicRegistry(nil, "subscriber")
	require.NoError(t, err)

	defaultRetry := extqueue.DefaultSubscriptionConfig("subscriber", "unused").Retry
	extendedRetry := extqueue.ExtendedSubscriptionConfig("subscriber", "unused").Retry

	tests := []struct {
		name          string
		topicKey      consumer.TopicKey
		consumerGroup string
		wantRetry     extqueue.RetryConfig
	}{
		{name: "process", topicKey: stovepipemq.TopicKeyProcess, consumerGroup: "stovepipe-process", wantRetry: defaultRetry},
		{name: "build", topicKey: stovepipemq.TopicKeyBuild, consumerGroup: "stovepipe-build", wantRetry: defaultRetry},
		{name: "buildsignal", topicKey: stovepipemq.TopicKeyBuildSignal, consumerGroup: "stovepipe-buildsignal", wantRetry: extendedRetry},
		{name: "buildanalysis", topicKey: stovepipemq.TopicKeyBuildAnalysis, consumerGroup: "stovepipe-buildanalysis", wantRetry: extendedRetry},
		{name: "issuetrack", topicKey: stovepipemq.TopicKeyIssueTrack, consumerGroup: "stovepipe-issuetrack", wantRetry: extendedRetry},
		{name: "projecttrack", topicKey: stovepipemq.TopicKeyProjectTrack, consumerGroup: "stovepipe-projecttrack", wantRetry: extendedRetry},
		{name: "fix", topicKey: stovepipemq.TopicKeyFix, consumerGroup: "stovepipe-fix", wantRetry: extendedRetry},
		{name: "record", topicKey: stovepipemq.TopicKeyRecord, consumerGroup: "stovepipe-record", wantRetry: extendedRetry},
		{name: "hook", topicKey: basehook.TopicKeyHook, consumerGroup: "stovepipe-hook", wantRetry: defaultRetry},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			config, ok := registry.SubscriptionConfig(tt.topicKey, tt.consumerGroup)
			require.True(t, ok)
			assert.Equal(t, tt.wantRetry, config.Retry)
		})
	}
}

func TestDLQSubscriptionRetryPoliciesRemainUnlimited(t *testing.T) {
	registry, _, deadLetter := registeredControllers(t)

	for _, controller := range deadLetter {
		t.Run(controller.Name(), func(t *testing.T) {
			config, ok := registry.SubscriptionConfig(controller.TopicKey(), controller.ConsumerGroup())
			require.True(t, ok)
			assert.Zero(t, config.Retry.MaxAttempts)
			assert.False(t, config.DLQ.Enabled)
		})
	}
}

func TestBuildAnalysisRegistration(t *testing.T) {
	registry, primary, deadLetter := registeredControllers(t)
	assert.Contains(t, topicKeys(primary), stovepipemq.TopicKeyBuildAnalysis)
	assert.Contains(t, topicKeys(deadLetter), dlq.TopicKey(stovepipemq.TopicKeyBuildAnalysis))

	dlqName, ok := registry.TopicName(dlq.TopicKey(stovepipemq.TopicKeyBuildAnalysis))
	require.True(t, ok)
	assert.Equal(t, "buildanalysis_dlq", dlqName)

	cfg, ok := registry.SubscriptionConfig(stovepipemq.TopicKeyBuildAnalysis, "stovepipe-buildanalysis")
	require.True(t, ok)
	assert.True(t, cfg.DLQ.Enabled)
	assert.Equal(t, "_dlq", cfg.DLQ.TopicSuffix)
}

func TestFakeSourceControlFactorySharesPromotionPerQueue(t *testing.T) {
	ctx := context.Background()
	factory := &fakeSourceControlFactory{}
	first, err := factory.For(sourcecontrol.Config{QueueName: "repo/main"})
	require.NoError(t, err)
	uri, err := first.Latest(ctx)
	require.NoError(t, err)
	applied, err := first.Promote(ctx, uri, "")
	require.NoError(t, err)
	require.True(t, applied)

	second, err := factory.For(sourcecontrol.Config{QueueName: "repo/main"})
	require.NoError(t, err)
	current, err := second.PromotionRef(ctx)
	require.NoError(t, err)
	assert.Equal(t, uri, current)
	other, err := factory.For(sourcecontrol.Config{QueueName: "repo/release"})
	require.NoError(t, err)
	current, err = other.PromotionRef(ctx)
	require.NoError(t, err)
	assert.Empty(t, current)
}

func TestStageControllersUseHostConfiguration(t *testing.T) {
	const queue = "configured-queue"

	for _, tt := range []struct {
		name         string
		topic        consumer.TopicKey
		notification proto.Message
		partition    string
	}{
		{
			"queue health metrics",
			stovepipemq.TopicKeyQueueHealthMetrics,
			&stovepipemq.PeriodicMetrics{QueueName: queue},
			queue,
		},
		{
			"open issue metrics",
			stovepipemq.TopicKeyOpenIssueMetrics,
			&stovepipemq.PeriodicMetrics{QueueName: queue},
			queue,
		},
		{
			"scheduling metrics",
			stovepipemq.TopicKeySchedulingMetrics,
			&stovepipemq.PeriodicMetrics{QueueName: queue},
			queue,
		},
		{
			"build signal",
			stovepipemq.TopicKeyBuildSignal,
			&stovepipemq.BuildSignal{Id: "build", QueueName: queue},
			"build",
		},
		{
			"build analysis",
			stovepipemq.TopicKeyBuildAnalysis,
			&stovepipemq.BuildAnalysis{Id: "build", QueueName: queue},
			"build",
		},
		{
			"issue tracking",
			stovepipemq.TopicKeyIssueTrack,
			&stovepipemq.IssueTrack{RequestId: "1", QueueName: queue},
			queue,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			configs := queueconfigmock.NewMockStore(ctrl)
			configs.EXPECT().Get(gomock.Any(), queue).Return(queueconfig.QueueConfig{}, assert.AnError)

			_, controllers, _ := registeredControllersWithConfig(t, configs)

			payload, err := stovepipemq.Marshal(tt.notification)
			require.NoError(t, err)

			message := entityqueue.NewMessage("notification", payload, tt.partition, nil)
			message.Tenant = queue

			delivery := consumermock.NewMockDelivery(ctrl)
			delivery.EXPECT().Message().Return(message)

			for _, controller := range controllers {
				if controller.TopicKey() == tt.topic {
					require.ErrorIs(t, controller.Process(context.Background(), delivery), assert.AnError)
					return
				}
			}

			require.Fail(t, "stage controller was not registered")
		})
	}
}

func TestLogEffectiveQueueConfigurations(t *testing.T) {
	for _, tt := range []struct {
		name      string
		listError error
	}{
		{"resolved settings", nil},
		{"lookup failure is a warning", assert.AnError},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			provider := queueconfigmock.NewMockStore(ctrl)
			configs := []queueconfig.QueueConfig{
				{Name: "ordinary", Stages: queueconfig.DefaultStages()},
				{Name: "fast", Stages: queueconfig.DefaultStages()},
			}
			configs[1].Stages.BuildAnalysis.PollDelayMs = 250
			provider.EXPECT().List(gomock.Any()).Return(configs, tt.listError)
			core, observed := observer.New(zap.InfoLevel)

			logEffectiveQueueConfigurations(context.Background(), zap.New(core), provider)

			entries := observed.All()
			if tt.listError != nil {
				require.Len(t, entries, 1)
				assert.Equal(t, zap.WarnLevel, entries[0].Level)
				assert.Contains(t, entries[0].ContextMap(), "error")
				return
			}

			require.Len(t, entries, len(configs))
			for i, cfg := range configs {
				assert.Equal(t, zap.InfoLevel, entries[i].Level)
				fields := entries[i].ContextMap()
				assert.Equal(t, cfg.Name, fields["queue"])
				assert.Equal(t, cfg.Stages, fields["stages"])
			}
		})
	}
}

func TestSeedPeriodicMetricsSchedulesAllTasksForEveryQueue(t *testing.T) {
	ctrl := gomock.NewController(t)
	queue := queuemock.NewMockQueue(ctrl)
	publisher := queuemock.NewMockPublisher(ctrl)
	queue.EXPECT().Publisher().Return(publisher).Times(8)
	for _, topic := range []string{"queuehealthmetrics", "openissuemetrics", "schedulingmetrics", "brokenprojectmetrics"} {
		for _, tenant := range []string{"first-queue", "second-queue"} {
			publisher.EXPECT().Publish(gomock.Any(), topic, gomock.Any()).
				DoAndReturn(func(_ context.Context, _ string, message entityqueue.Message) error {
					assert.Equal(t, tenant, message.Tenant)
					assert.Equal(t, tenant, message.PartitionKey)
					assert.Equal(t, topic, message.ID)

					payload := &stovepipemq.PeriodicMetrics{}
					require.NoError(t, stovepipemq.Unmarshal(message.Payload, payload))
					assert.Equal(t, tenant, payload.GetQueueName())
					return nil
				})
		}
	}
	registry, err := newTopicRegistry(queue, "subscriber")
	require.NoError(t, err)

	require.NoError(t, seedPeriodicMetrics(context.Background(), registry, []string{"first-queue", "second-queue"}))
}

func TestGreenProjectIndexRetriesIndependently(t *testing.T) {
	registry, primary, deadLetter := registeredControllers(t)
	assert.Contains(t, topicKeys(primary), stovepipemq.TopicKeyGreenProjectIndex)
	assert.NotContains(t, topicKeys(deadLetter), dlq.TopicKey(stovepipemq.TopicKeyGreenProjectIndex))
	cfg, ok := registry.SubscriptionConfig(stovepipemq.TopicKeyGreenProjectIndex, "stovepipe-greenprojectindex")
	require.True(t, ok)
	assert.Zero(t, cfg.Retry.MaxAttempts)
	assert.False(t, cfg.DLQ.Enabled)
}
