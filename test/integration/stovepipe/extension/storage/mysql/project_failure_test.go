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
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/uber/submitqueue/stovepipe/entity"
	"github.com/uber/submitqueue/stovepipe/extension/storage"
)

func testProjectFailureStore(t *testing.T, ctx context.Context, factory storage.Factory) {
	t.Helper()
	stores, err := factory.For(storage.Config{QueueName: "project-failures/main"})
	require.NoError(t, err)
	failures := stores.GetProjectFailureStore()
	for _, entry := range []entity.ProjectFailure{
		{Project: "service", RequestID: "9", URI: "git://repo/9", ObservedAtMs: 9000},
		{Project: "service", RequestID: "10", URI: "git://repo/10", ObservedAtMs: 10000},
		{Project: "Service", RequestID: "11", URI: "git://repo/11", ObservedAtMs: 11000},
	} {
		require.NoError(t, failures.Create(ctx, entry))
		duplicate := entry
		duplicate.ObservedAtMs++
		require.ErrorIs(t, failures.Create(ctx, duplicate), storage.ErrAlreadyExists)
	}
	rows, err := failures.List(ctx, "service", "", 10)
	require.NoError(t, err)
	require.Len(t, rows, 2)
	require.Equal(t, "9", rows[0].RequestID)
	require.Equal(t, "10", rows[1].RequestID)
	require.EqualValues(t, 9000, rows[0].ObservedAtMs)
	rows, err = failures.List(ctx, "service", "9", 1)
	require.NoError(t, err)
	require.Equal(t, "10", rows[0].RequestID)
	other, err := factory.For(storage.Config{QueueName: "project-failures/Main"})
	require.NoError(t, err)
	rows, err = other.GetProjectFailureStore().List(ctx, "service", "", 10)
	require.NoError(t, err)
	require.Empty(t, rows)
}
