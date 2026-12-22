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
	"database/sql"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/uber-go/tally"
	"github.com/uber/submitqueue/platform/consumer"
	consumermock "github.com/uber/submitqueue/platform/consumer/mock"
	"github.com/uber/submitqueue/platform/errs"
	yarpcclassifier "github.com/uber/submitqueue/platform/errs/yarpc"
	"github.com/uber/submitqueue/platform/extension/consumergate/noop"
	extqueue "github.com/uber/submitqueue/platform/extension/messagequeue"
	sqlqueue "github.com/uber/submitqueue/platform/extension/messagequeue/mysql"
	"github.com/uber/submitqueue/stovepipe/controller"
	"github.com/uber/submitqueue/stovepipe/controller/dlq"
	"github.com/uber/submitqueue/stovepipe/controller/fixtrack"
	mq "github.com/uber/submitqueue/stovepipe/core/messagequeue"
	"github.com/uber/submitqueue/stovepipe/core/requestlog"
	"github.com/uber/submitqueue/stovepipe/entity"
	"github.com/uber/submitqueue/stovepipe/extension/fixer"
	fixermock "github.com/uber/submitqueue/stovepipe/extension/fixer/mock"
	cfgprovider "github.com/uber/submitqueue/stovepipe/extension/queueconfig"
	cfgyaml "github.com/uber/submitqueue/stovepipe/extension/queueconfig/yaml"
	"github.com/uber/submitqueue/stovepipe/extension/storage"
	"go.uber.org/mock/gomock"
	"go.uber.org/yarpc/yarpcerrors"
	"go.uber.org/zap/zaptest"
)

func testFixTrackingDeadLetter(t *testing.T, db *sql.DB, stores storage.Factory) {
	const tenant = "repairs"
	logger := zaptest.NewLogger(t)
	q, err := sqlqueue.NewQueue(sqlqueue.Params{DB: db, Logger: logger, MetricsScope: tally.NoopScope, Tenants: []string{tenant}})
	require.NoError(t, err)
	defer q.Close()
	sub := extqueue.SingleMessageSubscriptionConfig("worker", "observe")
	sub.Retry.MaxAttempts = 2
	sub.Retry.InitialBackoffMs = 1
	sub.Retry.MaxBackoffMs = 10
	sub.PollIntervalMs = 10
	sub.PartitionDiscoveryIntervalMs = 10
	dead := extqueue.DLQSubscriptionConfig("worker", "recover")
	dead.PartitionDiscoveryIntervalMs = 10
	dead.PollIntervalMs = 10
	key := mq.TopicKeyFixTrack
	topic := "fixtrack"
	registry, err := consumer.NewTopicRegistry([]consumer.TopicConfig{{Key: key, Name: topic, Queue: q, Subscription: sub}, {Key: dlq.TopicKey(key), Name: topic + sub.DLQ.TopicSuffix, Queue: q, Subscription: dead}})
	require.NoError(t, err)
	deliveries, err := q.Subscriber().Subscribe(t.Context(), topic+sub.DLQ.TopicSuffix, dead)
	require.NoError(t, err)
	mocks := gomock.NewController(t)
	factory := fixermock.NewMockFactory(mocks)
	observer := fixermock.NewMockReportTracker(mocks)
	executor := struct {
		fixer.RepairExecutor
		fixer.ReportTracker
	}{fixermock.NewMockRepairExecutor(mocks), observer}
	factory.EXPECT().For(fixer.Config{QueueName: tenant}).Return([]fixer.Registration{{ID: "rep", Executor: executor}}, nil).AnyTimes()
	worker := consumer.New(logger.Sugar(), tally.NoopScope, registry, errs.NewClassifierProcessor(yarpcclassifier.Classifier), noop.New())
	require.NoError(t, worker.Register(fixtrack.NewController(stores, factory, requestlog.NewMaterializer(tally.NoopScope), pollingFixConfig(t, tenant), sub.ConsumerGroup)))
	require.NoError(t, worker.Start(t.Context()))
	defer func() { require.NoError(t, worker.Stop(time.Minute.Milliseconds())) }()
	record := controller.NewRecordFixReportController(stores, []string{tenant}, registry)
	recoverer := fixtrack.NewDLQController(logger.Sugar(), stores, requestlog.NewMaterializer(tally.NoopScope), dlq.TopicKey(key), dead.ConsumerGroup)
	scoped, err := stores.For(storage.Config{QueueName: tenant})
	require.NoError(t, err)
	for _, tt := range []struct {
		id    string
		err   error
		calls int
	}{{"denied", yarpcerrors.PermissionDeniedErrorf("denied"), 1}, {"exhausted", yarpcerrors.UnavailableErrorf("down"), sub.Retry.MaxAttempts}} {
		report := entity.FixReport{Queue: tenant, FixID: tt.id, ExecutorID: "rep", Payload: []byte(`{}`)}
		observer.EXPECT().ObserveFix(gomock.Any(), report).Return(entity.FixObservation{}, tt.err).Times(tt.calls)
		require.NoError(t, record.RecordFixReport(t.Context(), report))
		delivery := <-deliveries
		require.NotNil(t, delivery)
		d := consumermock.NewMockDelivery(mocks)
		d.EXPECT().Message().Return(delivery.Message()).Times(2)
		require.NoError(t, recoverer.Process(t.Context(), d))
		require.NoError(t, recoverer.Process(t.Context(), d))
		require.NoError(t, delivery.Ack(t.Context()))
		progress, err := scoped.GetFixReportStore().GetTrackingState(t.Context(), "rep", tt.id)
		require.NoError(t, err)
		require.Equal(t, entity.FixStateInconclusive, progress.Reports[report.ReportID].State)
		require.EqualValues(t, 1, progress.Version)
	}
}

// A postponed delivery blocks a whole partition; the next report must reach history before the held one redelivers.
func testReadySiblingWhileReportHeld(t *testing.T, db *sql.DB, stores storage.Factory) {
	const tenant, executorID, fixID, requestID = "report-hold", "repair", "run-7", int64(1)
	const link = "https://example.org/pull/17"
	ctx := t.Context()
	q, err := sqlqueue.NewQueue(sqlqueue.Params{DB: db, Logger: zaptest.NewLogger(t), MetricsScope: tally.NoopScope, Tenants: []string{tenant}})
	require.NoError(t, err)
	defer q.Close()
	sub := extqueue.SingleMessageSubscriptionConfig("worker", "siblings")
	sub.PollIntervalMs = 10
	sub.PartitionDiscoveryIntervalMs = 10
	registry, err := consumer.NewTopicRegistry([]consumer.TopicConfig{{Key: mq.TopicKeyFixTrack, Name: "fixtrack", Queue: q, Subscription: sub}})
	require.NoError(t, err)
	deliveries, err := q.Subscriber().Subscribe(ctx, "fixtrack", sub)
	require.NoError(t, err)
	record := controller.NewRecordFixReportController(stores, []string{tenant}, registry)
	scoped, err := stores.For(storage.Config{QueueName: tenant})
	require.NoError(t, err)
	require.NoError(t, scoped.GetFixReportStore().AssociateRequest(ctx, executorID, fixID, requestID))
	m := gomock.NewController(t)
	factory := fixermock.NewMockFactory(m)
	observer := fixermock.NewMockReportTracker(m)
	executor := struct {
		fixer.RepairExecutor
		fixer.ReportTracker
	}{fixermock.NewMockRepairExecutor(m), observer}
	factory.EXPECT().For(fixer.Config{QueueName: tenant}).Return([]fixer.Registration{{ID: executorID, Executor: executor}}, nil).Times(2)
	worker := fixtrack.NewController(stores, factory, requestlog.NewMaterializer(tally.NoopScope), pollingFixConfig(t, tenant), "siblings")
	for _, id := range []string{"pending-job", "ready-job"} {
		report := entity.FixReport{Queue: tenant, ExecutorID: executorID, FixID: fixID, ReportID: id, Payload: []byte(`{}`)}
		require.NoError(t, record.RecordFixReport(ctx, report))
		delivery := <-deliveries
		require.NotNil(t, delivery)
		var msg mq.FixTrack
		require.NoError(t, mq.Unmarshal(delivery.Message().Payload, &msg))
		require.Equal(t, id, msg.GetReportId())
		d := consumermock.NewMockDelivery(m)
		d.EXPECT().Message().Return(delivery.Message()).AnyTimes()
		if id == "pending-job" {
			observer.EXPECT().ObserveFix(gomock.Any(), report).Return(entity.FixObservation{State: entity.FixStatePending}, nil)
			var delay int64
			d.EXPECT().Hold(gomock.Any()).Do(func(ms int64) { delay = ms })
			require.NoError(t, worker.Process(ctx, d))
			require.Positive(t, delay)
			require.NoError(t, delivery.Postpone(ctx, delay))
			continue
		}
		observer.EXPECT().ObserveFix(gomock.Any(), report).Return(entity.FixObservation{State: entity.FixStateSucceeded, ChangeURLs: []string{link}}, nil)
		require.NoError(t, worker.Process(ctx, d))
		require.NoError(t, worker.Process(ctx, d))
		require.NoError(t, delivery.Ack(ctx))
	}
	events, err := scoped.GetRequestLogStore().List(ctx, requestID)
	require.NoError(t, err)
	require.Len(t, events, 2)
	require.ElementsMatch(t, []entity.RequestEvent{entity.RequestEventFixDispatched, entity.RequestEventFixAvailable}, []entity.RequestEvent{events[0].Event, events[1].Event})
	for _, log := range events {
		if log.Event == entity.RequestEventFixAvailable {
			require.Equal(t, link, log.Metadata[requestlog.MetadataKeyChangeURL])
		}
	}
}

func pollingFixConfig(t *testing.T, queue string) cfgprovider.Store {
	t.Helper()
	configs, err := cfgyaml.NewStore("", []string{queue})
	require.NoError(t, err)
	return configs
}

func testConfiguredFixPolling(t *testing.T, db *sql.DB, stores storage.Factory) {
	const tenant = "configured-polling"
	ctx := t.Context()
	q, err := sqlqueue.NewQueue(sqlqueue.Params{DB: db, Logger: zaptest.NewLogger(t), MetricsScope: tally.NoopScope, Tenants: []string{tenant}})
	require.NoError(t, err)
	defer q.Close()
	sub := extqueue.SingleMessageSubscriptionConfig("worker", "configured")
	sub.PollIntervalMs, sub.PartitionDiscoveryIntervalMs = 10, 10
	registry, err := consumer.NewTopicRegistry([]consumer.TopicConfig{{Key: mq.TopicKeyFixTrack, Name: "fixtrack", Queue: q, Subscription: sub}})
	require.NoError(t, err)
	deliveries, err := q.Subscriber().Subscribe(ctx, "fixtrack", sub)
	require.NoError(t, err)
	path := filepath.Join(t.TempDir(), "queues.yaml")
	require.NoError(t, os.WriteFile(path, []byte("stages: {fixTrack: {initialPollDelay: 13ms, maxPollDelay: 19ms, maxPendingChecks: 3}}"), 0600))
	configs, err := cfgyaml.NewStore(path, []string{tenant})
	require.NoError(t, err)
	m := gomock.NewController(t)
	factory := fixermock.NewMockFactory(m)
	observer := fixermock.NewMockReportTracker(m)
	executor := struct {
		fixer.RepairExecutor
		fixer.ReportTracker
	}{fixermock.NewMockRepairExecutor(m), observer}
	factory.EXPECT().For(fixer.Config{QueueName: tenant}).Return([]fixer.Registration{{ID: "repair", Executor: executor}}, nil).Times(2)
	report := entity.FixReport{Queue: tenant, ExecutorID: "repair", FixID: "job", Payload: []byte(`{}`)}
	gomock.InOrder(
		observer.EXPECT().ObserveFix(gomock.Any(), report).Return(entity.FixObservation{State: entity.FixStatePending}, nil),
		observer.EXPECT().ObserveFix(gomock.Any(), report).Return(entity.FixObservation{State: entity.FixStateSucceeded}, nil),
	)
	worker := fixtrack.NewController(stores, factory, requestlog.NewMaterializer(tally.NoopScope), configs, sub.ConsumerGroup)
	record := controller.NewRecordFixReportController(stores, []string{tenant}, registry)
	scoped, err := stores.For(storage.Config{QueueName: tenant})
	require.NoError(t, err)
	require.NoError(t, record.RecordFixReport(ctx, report))
	for pass := range 2 {
		raw := <-deliveries
		require.NotNil(t, raw)
		d := consumermock.NewMockDelivery(m)
		d.EXPECT().Message().Return(raw.Message())
		if pass == 0 {
			d.EXPECT().Hold(gomock.Any()).Do(func(delay int64) {
				require.NoError(t, raw.Postpone(ctx, delay))
			})
		}
		started := time.Now().UnixMilli()
		require.NoError(t, worker.Process(ctx, d))
		state, err := scoped.GetFixReportStore().GetTrackingState(ctx, "repair", "job")
		require.NoError(t, err)
		progress := state.Reports[""]
		if pass == 0 {
			require.Equal(t, entity.FixStatePending, progress.State)
			require.GreaterOrEqual(t, progress.NextCheckAt, started+13)
			require.LessOrEqual(t, progress.NextCheckAt, time.Now().UnixMilli()+13)
		} else {
			require.Equal(t, entity.FixStateSucceeded, progress.State)
			require.Zero(t, progress.NextCheckAt)
			require.NoError(t, raw.Ack(ctx))
		}
	}
}

func testManualFixReportPhases(t *testing.T, db *sql.DB, stores storage.Factory) {
	const tenant, executorID, fixID, requestID = "manual-reports", "repair", "run-1", int64(1)
	const url = "https://example.org/pull/18"
	ctx := t.Context()
	q, err := sqlqueue.NewQueue(sqlqueue.Params{DB: db, Logger: zaptest.NewLogger(t), MetricsScope: tally.NoopScope, Tenants: []string{tenant}})
	require.NoError(t, err)
	defer q.Close()
	sub := extqueue.SingleMessageSubscriptionConfig("worker", "manual")
	sub.PollIntervalMs = 10
	sub.PartitionDiscoveryIntervalMs = 10
	registry, err := consumer.NewTopicRegistry([]consumer.TopicConfig{{Key: mq.TopicKeyFixTrack, Name: "fixtrack", Queue: q, Subscription: sub}})
	require.NoError(t, err)
	deliveries, err := q.Subscriber().Subscribe(ctx, "fixtrack", sub)
	require.NoError(t, err)
	configFile := filepath.Join(t.TempDir(), "queues.yaml")
	require.NoError(t, os.WriteFile(configFile, []byte("queues:\n  - name: manual-reports\n    stages:\n      fixTrack:\n        manualWake: true\n"), 0600))
	cfg, err := cfgyaml.NewStore(configFile, []string{tenant})
	require.NoError(t, err)
	m := gomock.NewController(t)
	factory := fixermock.NewMockFactory(m)
	observer := fixermock.NewMockReportTracker(m)
	executor := struct {
		fixer.RepairExecutor
		fixer.ReportTracker
	}{fixermock.NewMockRepairExecutor(m), observer}
	factory.EXPECT().For(fixer.Config{QueueName: tenant}).Return([]fixer.Registration{{ID: executorID, Executor: executor}}, nil).Times(2)
	worker := fixtrack.NewController(stores, factory, requestlog.NewMaterializer(tally.NoopScope), cfg, "manual")
	record := controller.NewRecordFixReportController(stores, []string{tenant}, registry)
	scoped, err := stores.For(storage.Config{QueueName: tenant})
	require.NoError(t, err)
	reports := scoped.GetFixReportStore()
	require.NoError(t, reports.AssociateRequest(ctx, executorID, fixID, requestID))

	processPhase := func(report entity.FixReport, observation entity.FixObservation) entity.FixTrackingState {
		t.Helper()
		require.NoError(t, record.RecordFixReport(ctx, report))
		require.NoError(t, record.RecordFixReport(ctx, report))
		raw := <-deliveries
		require.NotNil(t, raw)
		d := consumermock.NewMockDelivery(m)
		d.EXPECT().Message().Return(raw.Message()).Times(2)
		observer.EXPECT().ObserveFix(gomock.Any(), report).DoAndReturn(func(context.Context, entity.FixReport) (entity.FixObservation, error) {
			events, err := scoped.GetRequestLogStore().List(ctx, requestID)
			require.NoError(t, err)
			require.Len(t, events, 1)
			require.Equal(t, entity.RequestEventFixDispatched, events[0].Event)
			return observation, nil
		})
		require.NoError(t, worker.Process(ctx, d))
		require.NoError(t, worker.Process(ctx, d)) // Redelivery after persistence but before acknowledgment.
		require.NoError(t, raw.Ack(ctx))
		snapshot, err := reports.GetTrackingState(ctx, executorID, fixID)
		require.NoError(t, err)
		return snapshot
	}

	started := entity.FixReport{Queue: tenant, ExecutorID: executorID, FixID: fixID, ReportID: "job/17/started", Payload: []byte(`{"job_id":17}`)}
	pending := entity.FixObservation{State: entity.FixStatePending}
	first := processPhase(started, pending)
	require.Equal(t, entity.FixReportProgress{FixObservation: pending}, first.Reports[started.ReportID])
	dispatched, err := scoped.GetRequestLogStore().List(ctx, requestID)
	require.NoError(t, err)
	require.Len(t, dispatched, 1)
	require.Equal(t, entity.RequestEventFixDispatched, dispatched[0].Event)

	published := started
	published.Payload = []byte(`{"job_id":17,"change_id":18}`)
	require.ErrorIs(t, record.RecordFixReport(ctx, published), storage.ErrAlreadyExists)
	published.ReportID = "job/17/published"
	verified := entity.FixObservation{State: entity.FixStateSucceeded, ChangeURLs: []string{url}}
	second := processPhase(published, verified)
	require.Equal(t, first.Reports[started.ReportID], second.Reports[started.ReportID])
	require.Equal(t, entity.FixReportProgress{FixObservation: verified}, second.Reports[published.ReportID])
	original, err := reports.Get(ctx, executorID, fixID, started.ReportID)
	require.NoError(t, err)
	require.Equal(t, started, original)
	events, err := scoped.GetRequestLogStore().List(ctx, requestID)
	require.NoError(t, err)
	require.Len(t, events, 2)
	require.Contains(t, events, dispatched[0])
	for _, log := range events {
		if log.ID != dispatched[0].ID {
			require.Equal(t, entity.RequestEventFixAvailable, log.Event)
			require.Equal(t, url, log.Metadata[requestlog.MetadataKeyChangeURL])
		}
	}
}
