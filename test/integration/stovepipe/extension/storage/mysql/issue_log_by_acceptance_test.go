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
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/uber/submitqueue/stovepipe/entity"
	"github.com/uber/submitqueue/stovepipe/extension/storage"
)

func testIssueLogByAcceptanceStore(t *testing.T, ctx context.Context, factory storage.Factory) {
	t.Helper()
	stores, err := factory.For(storage.Config{QueueName: "queue"})
	require.NoError(t, err)
	store := stores.GetIssueLogByAcceptanceStore()
	mapping := func(task, unit string, at int64, request string) entity.IssueLogByAcceptance {
		return entity.IssueLogByAcceptance{TaskID: task, UnitID: unit, AcceptedAtMs: at, RequestID: request}
	}
	wantIssue := []entity.IssueLogByAcceptance{
		mapping("test", "unit", 150, "99"), mapping("test", "unit", 150, "9"),
		mapping("test", "unit", 150, "42"), mapping("test", "unit", 150, "2"),
		mapping("test", "unit", 150, "10"), mapping("test", "unit", 100, "999"),
	}
	taskWide := mapping("test", "", 150, "42")
	otherTask := mapping("Test", "unit", 160, "500")
	otherUnit := mapping("test", "unit ", 150, "1")
	fixtures := append([]entity.IssueLogByAcceptance{}, wantIssue...)
	fixtures = append(fixtures, taskWide, otherTask, otherUnit,
		mapping("test", "unit", 200, "200"), mapping("test", "unit", 99, "9999"))
	for i := len(fixtures) - 1; i >= 0; i-- {
		require.NoError(t, store.Create(ctx, fixtures[i]))
	}
	require.ErrorIs(t, store.Create(ctx, wantIssue[0]), storage.ErrAlreadyExists)
	bounds := storage.RequestAcceptanceRange{AcceptedAtOrAfterMs: 100, AcceptedBeforeMs: 200, Limit: 50}
	emptyQueue, err := store.List(ctx, bounds)
	require.NoError(t, err)
	require.Empty(t, emptyQueue)

	duplicates := 0
	for _, entry := range fixtures {
		entry.TaskID, entry.UnitID = "", ""
		if err := store.Create(ctx, entry); err != nil {
			require.ErrorIs(t, err, storage.ErrAlreadyExists)
			duplicates++
		}
	}
	require.Equal(t, 1, duplicates)
	wantQueue := []entity.IssueLogByAcceptance{
		mapping("", "", 160, "500"), mapping("", "", 150, "99"), mapping("", "", 150, "9"),
		mapping("", "", 150, "42"), mapping("", "", 150, "2"), mapping("", "", 150, "10"),
		mapping("", "", 150, "1"), mapping("", "", 100, "999"),
	}
	foreign, err := factory.For(storage.Config{QueueName: "other"})
	require.NoError(t, err)
	require.NoError(t, foreign.GetIssueLogByAcceptanceStore().Create(ctx, wantIssue[0]))
	require.NoError(t, foreign.GetIssueLogByAcceptanceStore().Create(ctx, wantQueue[1]))

	for _, test := range []struct {
		name string
		read func(context.Context, storage.RequestAcceptanceRange) ([]entity.IssueLogByAcceptance, error)
		want []entity.IssueLogByAcceptance
	}{
		{"queue", store.List, wantQueue},
		{"issue", func(ctx context.Context, b storage.RequestAcceptanceRange) ([]entity.IssueLogByAcceptance, error) {
			return store.ListByIssue(ctx, "test", "unit", b)
		}, wantIssue},
		{"task-wide", func(ctx context.Context, b storage.RequestAcceptanceRange) ([]entity.IssueLogByAcceptance, error) {
			return store.ListByIssue(ctx, "test", "", b)
		}, []entity.IssueLogByAcceptance{taskWide}},
		{"case-sensitive task", func(ctx context.Context, b storage.RequestAcceptanceRange) ([]entity.IssueLogByAcceptance, error) {
			return store.ListByIssue(ctx, "Test", "unit", b)
		}, []entity.IssueLogByAcceptance{otherTask}},
		{"trailing-space unit", func(ctx context.Context, b storage.RequestAcceptanceRange) ([]entity.IssueLogByAcceptance, error) {
			return store.ListByIssue(ctx, "test", "unit ", b)
		}, []entity.IssueLogByAcceptance{otherUnit}},
		{"other queue requests", foreign.GetIssueLogByAcceptanceStore().List, wantQueue[1:2]},
		{"other queue issue", func(ctx context.Context, b storage.RequestAcceptanceRange) ([]entity.IssueLogByAcceptance, error) {
			return foreign.GetIssueLogByAcceptanceStore().ListByIssue(ctx, "test", "unit", b)
		}, wantIssue[:1]},
		{"missing issue", func(ctx context.Context, b storage.RequestAcceptanceRange) ([]entity.IssueLogByAcceptance, error) {
			return store.ListByIssue(ctx, "absent", "unit", b)
		}, []entity.IssueLogByAcceptance{}},
	} {
		t.Run(test.name, func(t *testing.T) {
			for _, limit := range []int{1, 2, 3, 50} {
				t.Run(fmt.Sprint(limit), func(t *testing.T) {
					b := bounds
					b.Limit = limit
					got := make([]entity.IssueLogByAcceptance, 0)
					for calls := 0; ; calls++ {
						require.LessOrEqual(t, calls, len(test.want))
						page, err := test.read(ctx, b)
						require.NoError(t, err)
						require.LessOrEqual(t, len(page), limit)
						if len(page) == 0 {
							break
						}
						got = append(got, page...)
						last := page[len(page)-1]
						b.Before = storage.RequestAcceptanceCursor{AcceptedAtMs: last.AcceptedAtMs, RequestID: last.RequestID}
					}
					require.Equal(t, test.want, got)
				})
			}
		})
	}

	maxTask, maxUnit := strings.Repeat("t", 255), strings.Repeat("é", 512)
	maxKey := mapping(maxTask, maxUnit, 150, "9223372036854775807")
	require.NoError(t, store.Create(ctx, maxKey))
	got, err := store.ListByIssue(ctx, maxTask, maxUnit, bounds)
	require.NoError(t, err)
	require.Equal(t, []entity.IssueLogByAcceptance{maxKey}, got)
}
