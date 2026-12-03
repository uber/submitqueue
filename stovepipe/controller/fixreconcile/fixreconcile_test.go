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

package fixreconcile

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
	"go.uber.org/zap"
)

func TestReconcileFix(t *testing.T) {
	now := time.Unix(1000, 0)
	pending := entity.FixObservation{State: entity.FixStatePending}
	published := entity.FixObservation{State: entity.FixStateSucceeded, ChangeURLs: []string{"https://example.org/repo/pull/2"}}
	result := entity.FixResult{Queue: "main", ExecutorID: "repair", FixID: "42", ResultJSON: json.RawMessage(`{}`)}
	for _, tt := range []struct {
		name       string
		current    entity.FixReconciliation
		observed   entity.FixObservation
		noExecutor bool
		want       entity.FixReconciliation
		holdMs     int64
		writeErr   error
	}{
		{name: "persist links and acknowledge", observed: published, want: entity.FixReconciliation{FixObservation: published}},
		{name: "persist pending before holding", observed: pending, want: entity.FixReconciliation{FixObservation: pending, NextCheckAt: now.Add(30 * time.Second).UnixMilli()}, holdMs: 30000},
		{name: "increase delay on the next check", current: entity.FixReconciliation{FixObservation: pending, Version: 1}, observed: pending, want: entity.FixReconciliation{FixObservation: pending, NextCheckAt: now.Add(time.Minute).UnixMilli()}, holdMs: 60000},
		{name: "early redelivery retains the persisted delay", current: entity.FixReconciliation{FixObservation: pending, NextCheckAt: now.Add(time.Minute).UnixMilli(), Version: 1}, holdMs: 60000},
		{name: "terminal replay does not observe again", current: entity.FixReconciliation{FixObservation: published, Version: 1}},
		{name: "stale write does not hold", observed: pending, want: entity.FixReconciliation{FixObservation: pending, NextCheckAt: now.Add(30 * time.Second).UnixMilli()}, writeErr: storage.ErrVersionMismatch},
		{name: "bound pending observations", current: entity.FixReconciliation{FixObservation: pending, Version: maxPendingChecks - 1}, observed: pending, want: entity.FixReconciliation{FixObservation: entity.FixObservation{State: entity.FixStateInconclusive, Reason: "poll_budget_exhausted"}}},
		{name: "missing reconciler is not a failed fix", noExecutor: true, want: entity.FixReconciliation{FixObservation: entity.FixObservation{State: entity.FixStateInconclusive, Reason: "reconciler_unavailable"}}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			mock := gomock.NewController(t)
			stores := storagemock.NewMockFactory(mock)
			queue := storagemock.NewMockStorage(mock)
			store := storagemock.NewMockFixResultStore(mock)
			executors := fixermock.NewMockFactory(mock)
			delivery := consumermock.NewMockDelivery(mock)
			payload, err := mq.Marshal(&mq.ReconcileFix{QueueName: result.Queue, ExecutorId: result.ExecutorID, FixId: result.FixID})
			require.NoError(t, err)
			delivery.EXPECT().Message().Return(entityqueue.Message{Tenant: result.Queue, Payload: payload})
			stores.EXPECT().For(storage.Config{QueueName: result.Queue}).Return(queue, nil)
			queue.EXPECT().GetFixResultStore().Return(store)
			last := store.EXPECT().GetReconciliation(gomock.Any(), result.ExecutorID, result.FixID).Return(tt.current, nil)
			if tt.want.State != "" {
				store.EXPECT().Get(gomock.Any(), result.ExecutorID, result.FixID).Return(result, nil)
				var registrations []fixer.Registration
				if !tt.noExecutor {
					observe := fixermock.NewMockResultReconciler(mock)
					observe.EXPECT().ObserveFix(gomock.Any(), result).Return(tt.observed, nil)
					executor := struct {
						fixer.RepairExecutor
						fixer.ResultReconciler
					}{fixermock.NewMockRepairExecutor(mock), observe}
					registrations = []fixer.Registration{{ID: result.ExecutorID, Executor: executor}}
				}
				executors.EXPECT().For(fixer.Config{QueueName: result.Queue}).Return(registrations, nil)
				last = store.EXPECT().UpdateReconciliation(gomock.Any(), result.ExecutorID, result.FixID, tt.want, tt.current.Version, tt.current.Version+1).Return(tt.writeErr)
			}
			if tt.holdMs != 0 {
				delivery.EXPECT().Hold(tt.holdMs).After(last)
			}
			c := &reconciliationController{stores: stores, executors: executors, now: func() time.Time { return now }}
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
	pending := entity.FixReconciliation{FixObservation: entity.FixObservation{State: entity.FixStatePending, ChangeURLs: []string{"https://example.org/pr/3"}}, NextCheckAt: 1000, Version: 3}
	terminal := pending
	terminal.State, terminal.Reason, terminal.NextCheckAt = entity.FixStateInconclusive, "reconciliation_abandoned", 0
	for _, tt := range []struct {
		name    string
		current entity.FixReconciliation
		write   bool
		err     error
	}{
		{"rejected before first observation", entity.FixReconciliation{}, true, nil},
		{"exhausted retries preserve links", pending, true, nil},
		{"lost CAS retries instead of acknowledging", pending, true, storage.ErrVersionMismatch},
		{"duplicate delivery preserves winner", terminal, false, nil},
	} {
		t.Run(tt.name, func(t *testing.T) {
			m := gomock.NewController(t)
			stores := storagemock.NewMockFactory(m)
			scoped := storagemock.NewMockStorage(m)
			store := storagemock.NewMockFixResultStore(m)
			d := consumermock.NewMockDelivery(m)
			payload, err := mq.Marshal(&mq.ReconcileFix{QueueName: "q", ExecutorId: "e", FixId: "f"})
			require.NoError(t, err)
			d.EXPECT().Message().Return(entityqueue.Message{Tenant: "q", Payload: payload})
			stores.EXPECT().For(storage.Config{QueueName: "q"}).Return(scoped, nil)
			scoped.EXPECT().GetFixResultStore().Return(store)
			store.EXPECT().GetReconciliation(gomock.Any(), "e", "f").Return(tt.current, nil)
			if tt.write {
				want := tt.current
				want.State, want.Reason, want.NextCheckAt = entity.FixStateInconclusive, "reconciliation_abandoned", 0
				store.EXPECT().UpdateReconciliation(gomock.Any(), "e", "f", want, tt.current.Version, tt.current.Version+1).Return(tt.err)
			}
			c := NewDLQController(zap.NewNop().Sugar(), stores, "fixreconcile_dlq", "dlq")
			require.ErrorIs(t, c.Process(t.Context(), d), tt.err)
		})
	}
}
