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

package dlq

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/uber/submitqueue/platform/consumer"
	"github.com/uber/submitqueue/stovepipe/core/requestlog"
	requestlogmock "github.com/uber/submitqueue/stovepipe/core/requestlog/mock"
	"github.com/uber/submitqueue/stovepipe/entity"
	"github.com/uber/submitqueue/stovepipe/extension/storage"
	storagemock "github.com/uber/submitqueue/stovepipe/extension/storage/mock"
	"go.uber.org/mock/gomock"
)

func expectBuildFinishedLog(materializer *requestlogmock.MockMaterializer, store storage.Storage, request entity.Request) *gomock.Call {
	return materializer.EXPECT().PersistLog(gomock.Any(), store, requestlog.NewRequestEventLog(
		request, entity.RequestEventBuildFinished, request.TerminalBuildID,
		map[string]string{requestlog.MetadataKeyBuildID: request.TerminalBuildID},
	))
}

func TestEarlierStageRecovery(t *testing.T) {
	stages := []struct {
		name       string
		controller func(*testing.T, *gomock.Controller) (consumer.Controller, dlqMocks)
		payload    func(*testing.T, string) []byte
	}{
		{"process", newController, processPayload},
		{"build", newBuildController, buildPayload},
	}
	for _, stage := range stages {
		t.Run(stage.name, func(t *testing.T) {
			for _, outcome := range []struct {
				status entity.BuildStatus
				state  entity.RequestState
				reason entity.RequestOutcomeReason
			}{
				{entity.BuildStatusSucceeded, entity.RequestStateSucceeded, entity.RequestOutcomeReasonBuildSucceeded},
				{entity.BuildStatusFailed, entity.RequestStateFailed, entity.RequestOutcomeReasonBuildFailed},
				{entity.BuildStatusCancelled, entity.RequestStateCancelled, entity.RequestOutcomeReasonBuildCancelled},
			} {
				t.Run(string(outcome.status)+" survives interrupted history publication", func(t *testing.T) {
					ctrl := gomock.NewController(t)
					c, m := stage.controller(t, ctrl)
					builds := storagemock.NewMockBuildStore(ctrl)
					m.store.EXPECT().GetBuildStore().Return(builds)
					b := build()
					b.Status = outcome.status
					builds.EXPECT().Get(gomock.Any(), testBuildID).Return(b, nil)
					request := requestWithState(entity.RequestStateProcessing)
					request.BuildID = testBuildID
					updated := request
					updated.State, updated.TerminalBuildID, updated.OutcomeReason = outcome.state, testBuildID, outcome.reason
					retained := updated
					retained.Version++
					log := requestlog.NewRequestStateLog(retained, outcome.reason)
					log.Metadata[requestlog.MetadataKeyBuildID] = testBuildID
					gomock.InOrder(
						m.reqStore.EXPECT().Get(gomock.Any(), testID).Return(request, nil),
						m.queueStore.EXPECT().Get(gomock.Any(), testQueue).Return(entity.Queue{Name: testQueue, InFlightCount: 1, Version: 5}, nil),
						m.queueStore.EXPECT().Update(gomock.Any(), entity.Queue{Name: testQueue, Version: 5}, int32(5), int32(6)).Return(nil),
						m.reqStore.EXPECT().Update(gomock.Any(), updated, request.Version, retained.Version).Return(nil),
						expectBuildFinishedLog(m.materializer, m.store, retained).Return(nil),
						m.materializer.EXPECT().PersistLog(gomock.Any(), m.store, log).Return(assert.AnError),
						m.reqStore.EXPECT().Get(gomock.Any(), testID).Return(retained, nil),
						expectBuildFinishedLog(m.materializer, m.store, retained).Return(nil),
						m.materializer.EXPECT().PersistLog(gomock.Any(), m.store, log).Return(nil),
					)
					d := delivery(t, ctrl, stage.payload(t, testID))
					require.ErrorIs(t, c.Process(queueContext(), d), assert.AnError)
					require.NoError(t, c.Process(queueContext(), d))
				})
			}

			for _, tt := range []struct {
				name    string
				build   entity.Build
				readErr error
				wantErr bool
			}{
				{"missing build fails conservatively", entity.Build{}, storage.ErrNotFound, false},
				{"running build fails conservatively", build(), nil, false},
				{"build read failure retries without changing the request", entity.Build{}, assert.AnError, true},
				{"another request's build is not used", entity.Build{ID: testBuildID, RequestID: "another-request", Status: entity.BuildStatusSucceeded}, nil, true},
			} {
				t.Run(tt.name, func(t *testing.T) {
					ctrl := gomock.NewController(t)
					c, m := stage.controller(t, ctrl)
					builds := storagemock.NewMockBuildStore(ctrl)
					m.store.EXPECT().GetBuildStore().Return(builds)
					builds.EXPECT().Get(gomock.Any(), testBuildID).Return(tt.build, tt.readErr)
					request := requestWithState(entity.RequestStateProcessing)
					request.BuildID = testBuildID
					m.reqStore.EXPECT().Get(gomock.Any(), testID).Return(request, nil)
					if !tt.wantErr {
						updated := request
						updated.State, updated.OutcomeReason = entity.RequestStateFailed, entity.RequestOutcomeReasonProcessingFailed
						retained := updated
						retained.Version++
						gomock.InOrder(
							m.queueStore.EXPECT().Get(gomock.Any(), testQueue).Return(entity.Queue{Name: testQueue}, nil),
							m.reqStore.EXPECT().Update(gomock.Any(), updated, request.Version, retained.Version).Return(nil),
							m.materializer.EXPECT().PersistLog(gomock.Any(), m.store, requestlog.NewRequestStateLog(retained, updated.OutcomeReason)).Return(nil),
						)
					}
					err := c.Process(queueContext(), delivery(t, ctrl, stage.payload(t, testID)))
					if tt.wantErr {
						require.Error(t, err)
					} else {
						require.NoError(t, err)
					}
				})
			}

			t.Run("concurrent terminal winner is retained on retry", func(t *testing.T) {
				ctrl := gomock.NewController(t)
				c, m := stage.controller(t, ctrl)
				builds := storagemock.NewMockBuildStore(ctrl)
				m.store.EXPECT().GetBuildStore().Return(builds)
				b := build()
				b.Status = entity.BuildStatusSucceeded
				builds.EXPECT().Get(gomock.Any(), testBuildID).Return(b, nil)
				request := requestWithState(entity.RequestStateProcessing)
				request.BuildID = testBuildID
				winner := request
				winner.State, winner.TerminalBuildID, winner.OutcomeReason = entity.RequestStateCancelled, "another-build", entity.RequestOutcomeReasonBuildCancelled
				winner.Version++
				log := requestlog.NewRequestStateLog(winner, winner.OutcomeReason)
				log.Metadata[requestlog.MetadataKeyBuildID] = winner.TerminalBuildID
				gomock.InOrder(
					m.reqStore.EXPECT().Get(gomock.Any(), testID).Return(request, nil),
					m.queueStore.EXPECT().Get(gomock.Any(), testQueue).Return(entity.Queue{Name: testQueue}, nil),
					m.reqStore.EXPECT().Update(gomock.Any(), gomock.Any(), request.Version, winner.Version).Return(storage.ErrVersionMismatch),
					m.reqStore.EXPECT().Get(gomock.Any(), testID).Return(winner, nil),
					expectBuildFinishedLog(m.materializer, m.store, winner).Return(nil),
					m.materializer.EXPECT().PersistLog(gomock.Any(), m.store, log).Return(nil),
				)
				d := delivery(t, ctrl, stage.payload(t, testID))
				require.ErrorIs(t, c.Process(queueContext(), d), storage.ErrVersionMismatch)
				require.NoError(t, c.Process(queueContext(), d))
			})
		})
	}
}
