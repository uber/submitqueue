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
	"github.com/uber/submitqueue/stovepipe/core/queueconfig"
	"github.com/uber/submitqueue/stovepipe/entity"
	"github.com/uber/submitqueue/stovepipe/extension/fixer"
	fixermock "github.com/uber/submitqueue/stovepipe/extension/fixer/mock"
	configmock "github.com/uber/submitqueue/stovepipe/extension/queueconfig/mock"
	"github.com/uber/submitqueue/stovepipe/extension/storage"
	storagemock "github.com/uber/submitqueue/stovepipe/extension/storage/mock"
	"go.uber.org/mock/gomock"
	"go.uber.org/zap"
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
		manual     bool
		want       entity.FixTrackingState
		holdMs     int64
		writeErr   error
	}{
		{name: "persist links and acknowledge", observed: published, want: entity.FixTrackingState{UnnamedChecks: 1, FixObservation: published, Availability: map[string]entity.FixAvailability{published.ChangeURLs[0]: {}}}},
		{name: "persist pending before holding", observed: pending, want: entity.FixTrackingState{UnnamedChecks: 1, FixObservation: pending, NextCheckAt: now.Add(30 * time.Second).UnixMilli()}, holdMs: 30000},
		{name: "increase delay on the next check", current: entity.FixTrackingState{FixObservation: pending, NextCheckAt: now.UnixMilli(), Version: 1}, observed: pending, want: entity.FixTrackingState{UnnamedChecks: 2, FixObservation: pending, NextCheckAt: now.Add(time.Minute).UnixMilli()}, holdMs: 60000},
		{name: "early redelivery retains the persisted delay", current: entity.FixTrackingState{FixObservation: pending, NextCheckAt: now.Add(time.Minute).UnixMilli(), Version: 1}, holdMs: 60000},
		{name: "terminal replay does not observe again", current: entity.FixTrackingState{FixObservation: published, Version: 1}},
		{name: "stale write does not hold", observed: pending, want: entity.FixTrackingState{UnnamedChecks: 1, FixObservation: pending, NextCheckAt: now.Add(30 * time.Second).UnixMilli()}, writeErr: storage.ErrVersionMismatch},
		{name: "bound pending observations", current: entity.FixTrackingState{FixObservation: pending, NextCheckAt: now.UnixMilli(), Version: maxPendingChecks - 1}, observed: pending, want: entity.FixTrackingState{UnnamedChecks: maxPendingChecks, FixObservation: entity.FixObservation{State: entity.FixStateInconclusive, Reason: "poll_budget_exhausted"}}},
		{name: "manual observes despite a previous polling deadline and does not exhaust or hold", manual: true, current: entity.FixTrackingState{FixObservation: pending, NextCheckAt: now.Add(time.Hour).UnixMilli(), Version: maxPendingChecks - 1}, observed: pending, want: entity.FixTrackingState{FixObservation: pending, UnnamedChecks: maxPendingChecks - 1}},
		{name: "switching to polling does not reopen an acknowledged manual phase", current: entity.FixTrackingState{FixObservation: pending, Version: 1}},
		{name: "missing report tracker is not a failed fix", noExecutor: true, want: entity.FixTrackingState{UnnamedChecks: 1, FixObservation: entity.FixObservation{State: entity.FixStateInconclusive, Reason: "tracker_unavailable"}}},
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
			queue.EXPECT().GetFixReportStore().Return(store).AnyTimes()
			store.EXPECT().ListRequests(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(nil, nil).AnyTimes()
			last := store.EXPECT().GetTrackingState(gomock.Any(), report.ExecutorID, report.FixID).Return(tt.current, nil)
			if tt.want.State != "" {
				store.EXPECT().Get(gomock.Any(), report.ExecutorID, report.FixID, "").Return(report, nil)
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
				tt.want.Version = tt.current.Version
				last = store.EXPECT().UpdateTrackingState(gomock.Any(), report.ExecutorID, report.FixID, tt.want, tt.current.Version, tt.current.Version+1).Return(tt.writeErr)
			}
			if tt.holdMs != 0 {
				delivery.EXPECT().Hold(tt.holdMs).After(last)
			}
			configs := configmock.NewMockStore(mock)
			if tt.want.State != "" || tt.holdMs != 0 {
				cfg := queueconfig.QueueConfig{Name: report.Queue, Stages: queueconfig.DefaultStages()}
				cfg.Stages.FixTrack.ManualWake = tt.manual
				configs.EXPECT().Get(gomock.Any(), report.Queue).Return(cfg, nil)
			}
			c := &trackingController{configs: configs, stores: stores, executors: executors, now: func() time.Time { return now }}
			err = c.Process(t.Context(), delivery)
			if tt.writeErr == nil {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, tt.writeErr)
			}
		})
	}
}

func TestDeadLetterRetainsOutcome(t *testing.T) {
	pending := entity.FixTrackingState{FixObservation: entity.FixObservation{State: entity.FixStatePending, ChangeURLs: []string{"https://example.org/pr/3"}}, NextCheckAt: 1000, Version: 3}
	terminal := pending
	terminal.State, terminal.Reason, terminal.NextCheckAt = entity.FixStateInconclusive, "tracking_abandoned", 0
	for _, tt := range []struct {
		name    string
		current entity.FixTrackingState
		write   bool
		err     error
	}{
		{"rejected before first observation", entity.FixTrackingState{}, true, nil},
		{"exhausted retries preserve links", pending, true, nil},
		{"lost CAS retries instead of acknowledging", pending, true, storage.ErrVersionMismatch},
		{"duplicate delivery preserves winner", terminal, false, nil},
		{"late dead letter preserves an acknowledged manual phase", entity.FixTrackingState{FixObservation: pending.FixObservation, Version: 1}, false, nil},
	} {
		t.Run(tt.name, func(t *testing.T) {
			m := gomock.NewController(t)
			stores := storagemock.NewMockFactory(m)
			scoped := storagemock.NewMockStorage(m)
			store := storagemock.NewMockFixReportStore(m)
			d := consumermock.NewMockDelivery(m)
			payload, err := mq.Marshal(&mq.FixTrack{QueueName: "q", ExecutorId: "e", FixId: "f"})
			require.NoError(t, err)
			d.EXPECT().Message().Return(entityqueue.Message{Tenant: "q", Payload: payload})
			stores.EXPECT().For(storage.Config{QueueName: "q"}).Return(scoped, nil)
			scoped.EXPECT().GetFixReportStore().Return(store)
			store.EXPECT().GetTrackingState(gomock.Any(), "e", "f").Return(tt.current, nil)
			if tt.write {
				store.EXPECT().Get(gomock.Any(), "e", "f", "").Return(entity.FixReport{}, nil)
				want := tt.current
				want.UnnamedChecks = tt.current.Version + 1
				want.State, want.Reason, want.NextCheckAt = entity.FixStateInconclusive, "tracking_abandoned", 0
				store.EXPECT().UpdateTrackingState(gomock.Any(), "e", "f", want, tt.current.Version, tt.current.Version+1).Return(tt.err)
			}
			c := NewDLQController(zap.NewNop().Sugar(), stores, nil, "fixtrack_dlq", "dlq")
			require.ErrorIs(t, c.Process(t.Context(), d), tt.err)
		})
	}
}
