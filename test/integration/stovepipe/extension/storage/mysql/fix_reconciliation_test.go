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
	"database/sql"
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
	"github.com/uber/submitqueue/stovepipe/controller/fixreconcile"
	mq "github.com/uber/submitqueue/stovepipe/core/messagequeue"
	"github.com/uber/submitqueue/stovepipe/entity"
	"github.com/uber/submitqueue/stovepipe/extension/fixer"
	fixermock "github.com/uber/submitqueue/stovepipe/extension/fixer/mock"
	"github.com/uber/submitqueue/stovepipe/extension/storage"
	"go.uber.org/mock/gomock"
	"go.uber.org/yarpc/yarpcerrors"
	"go.uber.org/zap/zaptest"
)

func testReconcileDeadLetter(t *testing.T, db *sql.DB, stores storage.Factory) {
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
	key := mq.TopicKeyFixReconcile
	topic := "fixreconcile"
	registry, err := consumer.NewTopicRegistry([]consumer.TopicConfig{{Key: key, Name: topic, Queue: q, Subscription: sub}, {Key: dlq.TopicKey(key), Name: topic + sub.DLQ.TopicSuffix, Queue: q, Subscription: dead}})
	require.NoError(t, err)
	deliveries, err := q.Subscriber().Subscribe(t.Context(), topic+sub.DLQ.TopicSuffix, dead)
	require.NoError(t, err)
	mocks := gomock.NewController(t)
	factory := fixermock.NewMockFactory(mocks)
	observer := fixermock.NewMockResultReconciler(mocks)
	executor := struct {
		fixer.RepairExecutor
		fixer.ResultReconciler
	}{fixermock.NewMockRepairExecutor(mocks), observer}
	factory.EXPECT().For(fixer.Config{QueueName: tenant}).Return([]fixer.Registration{{ID: "rep", Executor: executor}}, nil).AnyTimes()
	worker := consumer.New(logger.Sugar(), tally.NoopScope, registry, errs.NewClassifierProcessor(yarpcclassifier.Classifier), noop.New())
	require.NoError(t, worker.Register(fixreconcile.NewController(stores, factory, sub.ConsumerGroup)))
	require.NoError(t, worker.Start(t.Context()))
	defer func() { require.NoError(t, worker.Stop(time.Minute.Milliseconds())) }()
	record := controller.NewRecordFixResultController(stores, []string{tenant}, registry)
	recoverer := fixreconcile.NewDLQController(logger.Sugar(), stores, dlq.TopicKey(key), dead.ConsumerGroup)
	scoped, err := stores.For(storage.Config{QueueName: tenant})
	require.NoError(t, err)
	for _, tt := range []struct {
		id    string
		err   error
		calls int
	}{{"denied", yarpcerrors.PermissionDeniedErrorf("denied"), 1}, {"exhausted", yarpcerrors.UnavailableErrorf("down"), sub.Retry.MaxAttempts}} {
		report := entity.FixResult{Queue: tenant, FixID: tt.id, ExecutorID: "rep", ResultJSON: []byte(`{}`)}
		observer.EXPECT().ObserveFix(gomock.Any(), report).Return(entity.FixObservation{}, tt.err).Times(tt.calls)
		require.NoError(t, record.RecordFixResult(t.Context(), report))
		delivery := <-deliveries
		require.NotNil(t, delivery)
		d := consumermock.NewMockDelivery(mocks)
		d.EXPECT().Message().Return(delivery.Message()).Times(2)
		require.NoError(t, recoverer.Process(t.Context(), d))
		require.NoError(t, recoverer.Process(t.Context(), d))
		require.NoError(t, delivery.Ack(t.Context()))
		progress, err := scoped.GetFixResultStore().GetReconciliation(t.Context(), "rep", tt.id)
		require.NoError(t, err)
		require.Equal(t, entity.FixStateInconclusive, progress.State)
		require.EqualValues(t, 1, progress.Version)
	}
}
