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

package fixtrack

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	entityqueue "github.com/uber/submitqueue/platform/base/messagequeue"
	consumermock "github.com/uber/submitqueue/platform/consumer/mock"
	mq "github.com/uber/submitqueue/stovepipe/core/messagequeue"
	"github.com/uber/submitqueue/stovepipe/entity"
	"github.com/uber/submitqueue/stovepipe/extension/fixer"
	fixermock "github.com/uber/submitqueue/stovepipe/extension/fixer/mock"
	"github.com/uber/submitqueue/stovepipe/extension/storage"
	storagemock "github.com/uber/submitqueue/stovepipe/extension/storage/mock"
	"go.uber.org/mock/gomock"
)

func TestFixTrack(t *testing.T) {
	now := time.Unix(1000, 0)
	pending := entity.FixObservation{State: entity.FixStatePending}
	published := entity.FixObservation{State: entity.FixStateSucceeded, ChangeURLs: []string{"https://example.org/repo/pull/2"}}
	report := entity.FixReport{Queue: "main", ExecutorID: "repair", FixID: "42", Payload: json.RawMessage(`{}`)}
	for _, tt := range []struct {
		name       string
		current    entity.FixTrackingState
		observed   entity.FixObservation
		noExecutor bool
		want       entity.FixTrackingState
		holdMs     int64
		writeErr   error
	}{
		{name: "persist links and acknowledge", observed: published, want: entity.FixTrackingState{FixObservation: published}},
		{name: "persist pending before holding", observed: pending, want: entity.FixTrackingState{FixObservation: pending, NextCheckAt: now.Add(30 * time.Second).UnixMilli()}, holdMs: 30000},
		{name: "increase delay on the next check", current: entity.FixTrackingState{FixObservation: pending, Version: 1}, observed: pending, want: entity.FixTrackingState{FixObservation: pending, NextCheckAt: now.Add(time.Minute).UnixMilli()}, holdMs: 60000},
		{name: "early redelivery retains the persisted delay", current: entity.FixTrackingState{FixObservation: pending, NextCheckAt: now.Add(time.Minute).UnixMilli(), Version: 1}, holdMs: 60000},
		{name: "terminal replay does not observe again", current: entity.FixTrackingState{FixObservation: published, Version: 1}},
		{name: "stale write does not hold", observed: pending, want: entity.FixTrackingState{FixObservation: pending, NextCheckAt: now.Add(30 * time.Second).UnixMilli()}, writeErr: storage.ErrVersionMismatch},
		{name: "bound pending observations", current: entity.FixTrackingState{FixObservation: pending, Version: maxPendingChecks - 1}, observed: pending, want: entity.FixTrackingState{FixObservation: entity.FixObservation{State: entity.FixStateInconclusive, Reason: "poll_budget_exhausted"}}},
		{name: "missing report tracker is not a failed fix", noExecutor: true, want: entity.FixTrackingState{FixObservation: entity.FixObservation{State: entity.FixStateInconclusive, Reason: "tracker_unavailable"}}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			mock := gomock.NewController(t)
			stores := storagemock.NewMockFactory(mock)
			queue := storagemock.NewMockStorage(mock)
			store := storagemock.NewMockFixReportStore(mock)
			executors := fixermock.NewMockFactory(mock)
			delivery := consumermock.NewMockDelivery(mock)
			payload, err := mq.Marshal(&mq.FixTrack{QueueName: report.Queue, ExecutorId: report.ExecutorID, FixId: report.FixID})
			require.NoError(t, err)
			delivery.EXPECT().Message().Return(entityqueue.Message{Tenant: report.Queue, Payload: payload})
			stores.EXPECT().For(storage.Config{QueueName: report.Queue}).Return(queue, nil)
			queue.EXPECT().GetFixReportStore().Return(store)
			last := store.EXPECT().GetTrackingState(gomock.Any(), report.ExecutorID, report.FixID).Return(tt.current, nil)
			if tt.want.State != "" {
				store.EXPECT().Get(gomock.Any(), report.ExecutorID, report.FixID).Return(report, nil)
				var registrations []fixer.Registration
				if !tt.noExecutor {
					observe := fixermock.NewMockReportTracker(mock)
					observe.EXPECT().ObserveFix(gomock.Any(), report).Return(tt.observed, nil)
					executor := struct {
						fixer.RepairExecutor
						fixer.ReportTracker
					}{fixermock.NewMockRepairExecutor(mock), observe}
					registrations = []fixer.Registration{{ID: report.ExecutorID, Executor: executor}}
				}
				executors.EXPECT().For(fixer.Config{QueueName: report.Queue}).Return(registrations, nil)
				last = store.EXPECT().UpdateTrackingState(gomock.Any(), report.ExecutorID, report.FixID, tt.want, tt.current.Version, tt.current.Version+1).Return(tt.writeErr)
			}
			if tt.holdMs != 0 {
				delivery.EXPECT().Hold(tt.holdMs).After(last)
			}
			c := &trackingController{stores: stores, executors: executors, now: func() time.Time { return now }}
			err = c.Process(t.Context(), delivery)
			if tt.writeErr == nil {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, tt.writeErr)
			}
		})
	}
}
