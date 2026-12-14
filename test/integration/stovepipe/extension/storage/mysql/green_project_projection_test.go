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

	"github.com/stretchr/testify/require"
	"github.com/uber/submitqueue/stovepipe/extension/storage"
)

func testGreenProjectProjection(t *testing.T, factory storage.Factory) {
	t.Helper()
	const project = "payments"
	ctx := t.Context()
	main, err := factory.For(storage.Config{QueueName: "green-project/main"})
	require.NoError(t, err)
	other, err := factory.For(storage.Config{QueueName: "green-project/release"})
	require.NoError(t, err)
	store := main.GetGreenProjectStore()

	const early = "revision://repo/main/1002"
	const late = "revision://repo/main/1005"
	require.NoError(t, store.CreateForChange(ctx, "lineage-1", 5, late, []string{project, "search"}))
	require.NoError(t, store.CreateForChange(ctx, "lineage-1", 2, early, []string{project}))
	require.NoError(t, store.CreateForChange(ctx, "lineage-1", 2, early, []string{project}))
	for _, tc := range []struct {
		lineage, project string
		from             int64
		want             string
	}{
		{"lineage-1", project, 1, early},
		{"lineage-1", project, 2, early},
		{"lineage-1", project, 3, late},
		{"lineage-1", "search", 1, late},
		{"lineage-1", project, 6, ""},
		{"lineage-1", "Payments", 1, ""},
		{"lineage-2", project, 1, ""},
	} {
		uri, err := store.FindAtOrAfter(ctx, tc.lineage, tc.project, tc.from)
		require.NoError(t, err)
		require.Equal(t, tc.want, uri, "%s / %s from %d", tc.lineage, tc.project, tc.from)
	}
	uri, err := other.GetGreenProjectStore().FindAtOrAfter(ctx, "lineage-1", project, 2)
	require.NoError(t, err)
	require.Empty(t, uri)
}
