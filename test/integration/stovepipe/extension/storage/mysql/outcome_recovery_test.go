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

package mysql

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/uber-go/tally"
	entityqueue "github.com/uber/submitqueue/platform/base/messagequeue"
	"github.com/uber/submitqueue/platform/consumer"
	consumermock "github.com/uber/submitqueue/platform/consumer/mock"
	"github.com/uber/submitqueue/stovepipe/controller"
	"github.com/uber/submitqueue/stovepipe/controller/buildsignal"
	"github.com/uber/submitqueue/stovepipe/controller/dlq"
	mq "github.com/uber/submitqueue/stovepipe/core/messagequeue"
	"github.com/uber/submitqueue/stovepipe/core/requestlog"
	requestlogmock "github.com/uber/submitqueue/stovepipe/core/requestlog/mock"
	"github.com/uber/submitqueue/stovepipe/entity"
	"github.com/uber/submitqueue/stovepipe/extension/buildrunner"
	buildrunnermock "github.com/uber/submitqueue/stovepipe/extension/buildrunner/mock"
	cfgyaml "github.com/uber/submitqueue/stovepipe/extension/queueconfig/yaml"
	"github.com/uber/submitqueue/stovepipe/extension/storage"
	"go.uber.org/mock/gomock"
	"go.uber.org/zap"
)

func testEarlierStageOutcomeRecovery(t *testing.T, stores storage.Factory) {
	for _, stage := range []struct {
		name string
		new  func(*zap.SugaredLogger, tally.Scope, storage.Factory, requestlog.Materializer, consumer.TopicKey, string) consumer.Controller
		msg  func(string) ([]byte, error)
	}{
		{"process", dlq.NewDLQRequestController, func(queue string) ([]byte, error) {
			return mq.Marshal(&mq.ProcessRequest{Id: "1", QueueName: queue})
		}},
		{"build", dlq.NewDLQBuildController, func(queue string) ([]byte, error) {
			return mq.Marshal(&mq.BuildRequest{Id: "1", QueueName: queue})
		}},
	} {
		t.Run(stage.name, func(t *testing.T) {
			ctx := t.Context()
			queue := "outcome-recovery-" + stage.name
			store, err := stores.For(storage.Config{QueueName: queue})
			require.NoError(t, err)
			request := entity.Request{ID: "1", Queue: queue, URI: "git://repository/commit", State: entity.RequestStateProcessing, BuildID: "build-1", Version: 2}
			require.NoError(t, store.GetRequestStore().Create(ctx, request))
			require.NoError(t, store.GetQueueStore().Create(ctx, entity.Queue{Name: queue, InFlightCount: 1, Version: 1}))
			b := entity.Build{ID: request.BuildID, RequestID: request.ID, Status: entity.BuildStatusRunning, Version: 1}
			require.NoError(t, store.GetBuildStore().Create(ctx, b))
			materializer := requestlog.NewMaterializer(tally.NoopScope)
			accepted := request
			accepted.State, accepted.Version = entity.RequestStateAccepted, 1
			require.NoError(t, materializer.PersistLog(ctx, store, requestlog.NewRequestStateLog(accepted, entity.RequestOutcomeReasonUnknown)))

			mocks := gomock.NewController(t)
			runners := buildrunnermock.NewMockFactory(mocks)
			runner := buildrunnermock.NewMockBuildRunner(mocks)
			runners.EXPECT().For(buildrunner.Config{QueueName: queue}).Return(runner, nil)
			runner.EXPECT().Status(gomock.Any(), entity.BuildID{ID: b.ID}).Return(entity.BuildStatusSucceeded, nil, nil)
			unavailableHistory := requestlogmock.NewMockMaterializer(mocks)
			unavailableHistory.EXPECT().PersistLog(gomock.Any(), gomock.Any(), gomock.Any()).Return(assert.AnError)
			configs, err := cfgyaml.NewStore("", []string{queue})
			require.NoError(t, err)
			primary := buildsignal.NewController(zap.NewNop().Sugar(), tally.NoopScope, stores, configs, unavailableHistory, runners, consumer.TopicRegistry{}, mq.TopicKeyBuildSignal, "observer")
			signal, err := mq.Marshal(&mq.BuildSignal{Id: b.ID, QueueName: queue})
			require.NoError(t, err)
			d := consumermock.NewMockDelivery(mocks)
			signalMessage := entityqueue.NewMessage(b.ID, signal, b.ID, nil)
			signalMessage.Tenant = queue
			d.EXPECT().Message().Return(signalMessage)
			require.ErrorIs(t, primary.Process(ctx, d), assert.AnError)
			recorded, err := store.GetBuildStore().Get(ctx, b.ID)
			require.NoError(t, err)
			require.Equal(t, entity.BuildStatusSucceeded, recorded.Status)
			pending, err := store.GetRequestStore().Get(ctx, request.ID)
			require.NoError(t, err)
			require.Equal(t, entity.RequestStateProcessing, pending.State)

			recoverer := stage.new(zap.NewNop().Sugar(), tally.NoopScope, stores, materializer, dlq.TopicKey(consumer.TopicKey(stage.name)), "recovery")
			payload, err := stage.msg(queue)
			require.NoError(t, err)
			dead := consumermock.NewMockDelivery(mocks)
			deadMessage := entityqueue.NewMessage(request.ID, payload, request.ID, nil)
			deadMessage.Tenant = queue
			dead.EXPECT().Message().Return(deadMessage).Times(2)
			dead.EXPECT().Attempt().Return(1).Times(2)
			dead.EXPECT().Metadata().Return(nil).Times(2)
			require.NoError(t, recoverer.Process(ctx, dead))
			require.NoError(t, recoverer.Process(ctx, dead))

			history, err := controller.NewRequestHistoryController(zap.NewNop().Sugar(), tally.NoopScope, stores).GetRequestHistoryByID(ctx, entity.GetRequestHistoryByIDRequest{Queue: queue, ID: request.ID})
			require.NoError(t, err)
			require.Equal(t, entity.RequestStateSucceeded, history.RequestSummary.State)
			require.Equal(t, entity.RequestOutcomeReasonBuildSucceeded, history.RequestSummary.OutcomeReason)
			var states []entity.RequestState
			var events []entity.RequestEvent
			for _, entry := range history.Events {
				if entry.Event != "" {
					events = append(events, entry.Event)
					require.Equal(t, b.ID, entry.Metadata[requestlog.MetadataKeyBuildID])
				} else {
					states = append(states, entry.State)
					if entry.State == entity.RequestStateSucceeded {
						require.Equal(t, b.ID, entry.Metadata[requestlog.MetadataKeyBuildID])
					}
				}
			}
			require.Equal(t, []entity.RequestEvent{entity.RequestEventBuildFinished}, events)
			require.ElementsMatch(t, []entity.RequestState{entity.RequestStateAccepted, entity.RequestStateSucceeded}, states)
			finished, err := store.GetRequestStore().Get(ctx, request.ID)
			require.NoError(t, err)
			require.Equal(t, b.ID, finished.TerminalBuildID)
			require.EqualValues(t, 3, finished.Version)
			queueRow, err := store.GetQueueStore().Get(ctx, queue)
			require.NoError(t, err)
			require.Zero(t, queueRow.InFlightCount)
		})
	}
}
