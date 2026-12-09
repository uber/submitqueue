// Copyright (c) 2026 Uber Technologies, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package dependencyobservation

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/uber-go/tally"
	entityqueue "github.com/uber/submitqueue/platform/base/messagequeue"
	consumermock "github.com/uber/submitqueue/platform/consumer/mock"
	shared "github.com/uber/submitqueue/submitqueue/core/dependencyobservation"
	sqmq "github.com/uber/submitqueue/submitqueue/core/messagequeue"
	"github.com/uber/submitqueue/submitqueue/entity"
	"github.com/uber/submitqueue/submitqueue/extension/storage"
	storagemock "github.com/uber/submitqueue/submitqueue/extension/storage/mock"
	gwstorage "github.com/uber/submitqueue/submitqueue/gateway/extension/storage"
	gwmock "github.com/uber/submitqueue/submitqueue/gateway/extension/storage/mock"
	"go.uber.org/mock/gomock"
	"go.uber.org/zap"
)

func dependencyDelivery(t *testing.T, ctrl *gomock.Controller, observation entity.BatchDependencies) *consumermock.MockDelivery {
	t.Helper()
	payload, err := sqmq.Marshal(&sqmq.Log{Queue: observation.Queue, RequestId: "1", Type: "event", Event: sqmq.DependencyObservationEvent, DependencyObservation: sqmq.BatchDependenciesToProto(observation)})
	require.NoError(t, err)
	delivery := consumermock.NewMockDelivery(ctrl)
	msg := entityqueue.NewMessage("observation", payload, observation.Queue, nil)
	msg.Tenant = observation.Queue
	delivery.EXPECT().Message().Return(msg)
	return delivery
}

func projectionController(t *testing.T, ctrl *gomock.Controller) (*Controller, *storagemock.MockBatchDependencyProjectionStore) {
	t.Helper()
	store := storagemock.NewMockBatchDependencyProjectionStore(ctrl)
	aggregate := gwmock.NewMockStorage(ctrl)
	aggregate.EXPECT().GetBatchDependencyProjectionStore().Return(store).AnyTimes()
	factory := gwmock.NewMockFactory(ctrl)
	factory.EXPECT().For(gwstorage.Config{QueueName: "queue-a"}).Return(aggregate, nil).AnyTimes()
	return NewController(zap.NewNop().Sugar(), tally.NoopScope, factory), store
}

func TestProjectionCreateRaceReloadsWinner(t *testing.T) {
	ctrl := gomock.NewController(t)
	controller, store := projectionController(t, ctrl)
	incoming := observationFixture()
	winner := shared.Clone(incoming)
	winner.DependencyVersions[0].Version++
	current := entity.BatchDependencyProjection{Observation: winner, Coherent: true, Version: 1}
	gomock.InOrder(store.EXPECT().Get(gomock.Any(), "100").Return(entity.BatchDependencyProjection{}, storage.ErrNotFound), store.EXPECT().Create(gomock.Any(), gomock.Any()).Return(storage.ErrAlreadyExists), store.EXPECT().Get(gomock.Any(), "100").Return(current, nil))
	require.NoError(t, controller.Process(t.Context(), dependencyDelivery(t, ctrl, incoming)))
}

func TestProjectionCASRaceReappliesAgainstWinner(t *testing.T) {
	ctrl := gomock.NewController(t)
	controller, store := projectionController(t, ctrl)
	base := observationFixture()
	incoming := shared.Clone(base)
	incoming.PathSetVersion++
	winner := shared.Clone(base)
	winner.DependencyVersions[0].Version++
	gomock.InOrder(store.EXPECT().Get(gomock.Any(), "100").Return(entity.BatchDependencyProjection{Observation: base, Coherent: true, Version: 7}, nil), store.EXPECT().Update(gomock.Any(), gomock.Any(), int32(7), int32(8)).Return(storage.ErrVersionMismatch), store.EXPECT().Get(gomock.Any(), "100").Return(entity.BatchDependencyProjection{Observation: winner, Coherent: true, Version: 8}, nil), store.EXPECT().Update(gomock.Any(), gomock.Any(), int32(8), int32(9)).DoAndReturn(func(_ context.Context, next entity.BatchDependencyProjection, _, _ int32) error {
		assert.False(t, next.Coherent)
		assert.Equal(t, int32(8), next.Observation.PathSetVersion)
		assert.Equal(t, int32(3), next.Observation.DependencyVersions[0].Version)
		return nil
	}))
	require.NoError(t, controller.Process(t.Context(), dependencyDelivery(t, ctrl, incoming)))
	assert.Equal(t, int32(7), base.PathSetVersion)
}

func TestProjectionStoreFailureIsReturnedWithoutMutatingInput(t *testing.T) {
	for _, operation := range []string{"get", "create", "update"} {
		t.Run(operation, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			controller, store := projectionController(t, ctrl)
			incoming := observationFixture()
			cause := errors.New("store unavailable")
			switch operation {
			case "get":
				store.EXPECT().Get(gomock.Any(), "100").Return(entity.BatchDependencyProjection{}, cause)
			case "create":
				store.EXPECT().Get(gomock.Any(), "100").Return(entity.BatchDependencyProjection{}, storage.ErrNotFound)
				store.EXPECT().Create(gomock.Any(), gomock.Any()).Return(cause)
			case "update":
				old := shared.Clone(incoming)
				old.PathSetVersion--
				store.EXPECT().Get(gomock.Any(), "100").Return(entity.BatchDependencyProjection{Observation: old, Coherent: true, Version: 7}, nil)
				store.EXPECT().Update(gomock.Any(), gomock.Any(), int32(7), int32(8)).Return(cause)
			}
			require.ErrorIs(t, controller.Process(t.Context(), dependencyDelivery(t, ctrl, incoming)), cause)
			assert.Equal(t, int32(7), incoming.PathSetVersion)
		})
	}
}

func TestProjectionEnvelopeRejectsWithoutPrivateIdentifiers(t *testing.T) {
	for _, scenario := range []string{"malformed", "missing observation", "queue mismatch", "invalid stamp", "over cap"} {
		t.Run(scenario, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			controller, _ := projectionController(t, ctrl)
			observation := observationFixture()
			observation.Dependencies[0].RequestID = "9002"
			envelope := &sqmq.Log{Queue: "queue-a", RequestId: "1", Type: "event", Event: sqmq.DependencyObservationEvent, DependencyObservation: sqmq.BatchDependenciesToProto(observation)}
			switch scenario {
			case "missing observation":
				envelope.DependencyObservation = nil
			case "queue mismatch":
				envelope.DependencyObservation.Queue = "other"
			case "invalid stamp":
				envelope.DependencyObservation.HeadVersion = 0
			case "over cap":
				envelope.LastError = string(make([]byte, shared.MaxPayloadBytes))
			}
			payload, err := sqmq.Marshal(envelope)
			require.NoError(t, err)
			if scenario == "malformed" {
				payload = []byte("{")
			}
			msg := entityqueue.NewMessage("bad", payload, "queue-a", nil)
			msg.Tenant = "queue-a"
			delivery := consumermock.NewMockDelivery(ctrl)
			delivery.EXPECT().Message().Return(msg)
			require.Error(t, controller.Process(t.Context(), delivery))
		})
	}
}

func TestProjectionOrdinaryLogIsIgnored(t *testing.T) {
	ctrl := gomock.NewController(t)
	controller, _ := projectionController(t, ctrl)
	payload, err := sqmq.Marshal(&sqmq.Log{Queue: "queue-a", RequestId: "parent", Type: "status", Status: "speculating"})
	require.NoError(t, err)
	msg := entityqueue.NewMessage("ordinary", payload, "queue-a", nil)
	msg.Tenant = "queue-a"
	delivery := consumermock.NewMockDelivery(ctrl)
	delivery.EXPECT().Message().Return(msg)
	require.NoError(t, controller.Process(t.Context(), delivery))
}
