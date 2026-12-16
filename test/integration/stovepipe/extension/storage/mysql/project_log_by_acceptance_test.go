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

func testProjectLogByAcceptanceStore(t *testing.T, ctx context.Context, factory storage.Factory) {
	t.Helper()
	stores, err := factory.For(storage.Config{QueueName: "queue"})
	require.NoError(t, err)
	store := stores.GetProjectLogByAcceptanceStore()
	mapping := func(project string, at int64, request string) entity.ProjectLogByAcceptance {
		return entity.ProjectLogByAcceptance{Project: project, AcceptedAtMs: at, RequestID: request}
	}
	wantProject := []entity.ProjectLogByAcceptance{
		mapping("test", 150, "99"), mapping("test", 150, "9"),
		mapping("test", 150, "42"), mapping("test", 150, "2"),
		mapping("test", 150, "10"), mapping("test", 100, "999"),
	}
	otherProject := mapping("other", 150, "42")
	caseProject := mapping("Test", 160, "500")
	spaceProject := mapping("test ", 150, "1")
	fixtures := append([]entity.ProjectLogByAcceptance{}, wantProject...)
	fixtures = append(fixtures, otherProject, caseProject, spaceProject,
		mapping("test", 200, "200"), mapping("test", 99, "9999"))
	for i := len(fixtures) - 1; i >= 0; i-- {
		require.NoError(t, store.Create(ctx, fixtures[i]))
	}
	require.ErrorIs(t, store.Create(ctx, wantProject[0]), storage.ErrAlreadyExists)
	bounds := storage.RequestAcceptanceRange{AcceptedAtOrAfterMs: 100, AcceptedBeforeMs: 200, Limit: 50}
	emptyQueue, err := store.List(ctx, bounds)
	require.NoError(t, err)
	require.Empty(t, emptyQueue)

	duplicates := 0
	for _, entry := range fixtures {
		entry.Project = ""
		if err := store.Create(ctx, entry); err != nil {
			require.ErrorIs(t, err, storage.ErrAlreadyExists)
			duplicates++
		}
	}
	require.Equal(t, 1, duplicates)
	wantQueue := []entity.ProjectLogByAcceptance{
		mapping("", 160, "500"), mapping("", 150, "99"), mapping("", 150, "9"),
		mapping("", 150, "42"), mapping("", 150, "2"), mapping("", 150, "10"),
		mapping("", 150, "1"), mapping("", 100, "999"),
	}
	foreign, err := factory.For(storage.Config{QueueName: "other"})
	require.NoError(t, err)
	require.NoError(t, foreign.GetProjectLogByAcceptanceStore().Create(ctx, wantProject[0]))
	require.NoError(t, foreign.GetProjectLogByAcceptanceStore().Create(ctx, wantQueue[1]))

	for _, test := range []struct {
		name string
		read func(context.Context, storage.RequestAcceptanceRange) ([]entity.ProjectLogByAcceptance, error)
		want []entity.ProjectLogByAcceptance
	}{
		{"queue", store.List, wantQueue},
		{"project", func(ctx context.Context, b storage.RequestAcceptanceRange) ([]entity.ProjectLogByAcceptance, error) {
			return store.ListByProject(ctx, "test", b)
		}, wantProject},
		{"case-sensitive project", func(ctx context.Context, b storage.RequestAcceptanceRange) ([]entity.ProjectLogByAcceptance, error) {
			return store.ListByProject(ctx, "Test", b)
		}, []entity.ProjectLogByAcceptance{caseProject}},
		{"trailing-space project", func(ctx context.Context, b storage.RequestAcceptanceRange) ([]entity.ProjectLogByAcceptance, error) {
			return store.ListByProject(ctx, "test ", b)
		}, []entity.ProjectLogByAcceptance{spaceProject}},
		{"other queue requests", foreign.GetProjectLogByAcceptanceStore().List, wantQueue[1:2]},
		{"other queue project", func(ctx context.Context, b storage.RequestAcceptanceRange) ([]entity.ProjectLogByAcceptance, error) {
			return foreign.GetProjectLogByAcceptanceStore().ListByProject(ctx, "test", b)
		}, wantProject[:1]},
		{"missing project", func(ctx context.Context, b storage.RequestAcceptanceRange) ([]entity.ProjectLogByAcceptance, error) {
			return store.ListByProject(ctx, "absent", b)
		}, []entity.ProjectLogByAcceptance{}},
	} {
		t.Run(test.name, func(t *testing.T) {
			for _, limit := range []int{1, 2, 3, 50} {
				t.Run(fmt.Sprint(limit), func(t *testing.T) {
					b := bounds
					b.Limit = limit
					got := make([]entity.ProjectLogByAcceptance, 0)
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

	maxProject := strings.Repeat("é", 510)
	maxKey := mapping(maxProject, 150, "9223372036854775807")
	require.NoError(t, store.Create(ctx, maxKey))
	got, err := store.ListByProject(ctx, maxProject, bounds)
	require.NoError(t, err)
	require.Equal(t, []entity.ProjectLogByAcceptance{maxKey}, got)
}
