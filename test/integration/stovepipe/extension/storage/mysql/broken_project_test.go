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
	mysqlstorage "github.com/uber/submitqueue/stovepipe/extension/storage/mysql"
)

func testBrokenProjectStore(t *testing.T, ctx context.Context, backend *mysqlstorage.Storage) {
	t.Helper()
	stores, err := backend.For("broken-projects/main")
	require.NoError(t, err)
	index := stores.GetBrokenProjectStore()
	for _, entry := range []entity.BrokenProject{{RequestID: "9", Project: "a"}, {RequestID: "10", Project: "b"}, {RequestID: "10", Project: "a"}, {RequestID: "11", Project: "a"}} {
		require.NoError(t, index.Create(ctx, entry))
		require.ErrorIs(t, index.Create(ctx, entry), storage.ErrAlreadyExists)
	}
	bounds := storage.BrokenProjectRange{AfterRequestID: "9", Limit: 1}
	rows, err := index.List(ctx, bounds)
	require.NoError(t, err)
	require.Equal(t, []entity.BrokenProject{{RequestID: "10", Project: "a"}}, rows)
	bounds.After = rows[0]
	require.NoError(t, index.Delete(ctx, rows[0]))
	rows, err = index.List(ctx, bounds)
	require.NoError(t, err)
	require.Equal(t, []entity.BrokenProject{{RequestID: "10", Project: "b"}}, rows)
	bounds.After = rows[0]
	rows, err = index.List(ctx, bounds)
	require.NoError(t, err)
	require.Equal(t, []entity.BrokenProject{{RequestID: "11", Project: "a"}}, rows)
	require.NoError(t, index.Delete(ctx, entity.BrokenProject{RequestID: "9", Project: "a"}))
	rows, err = index.List(ctx, storage.BrokenProjectRange{AfterRequestID: "10", Limit: 10})
	require.NoError(t, err)
	require.Equal(t, []entity.BrokenProject{{RequestID: "11", Project: "a"}}, rows)
	other, err := backend.For("broken-projects/Main")
	require.NoError(t, err)
	rows, err = other.GetBrokenProjectStore().List(ctx, storage.BrokenProjectRange{Limit: 10})
	require.NoError(t, err)
	require.Empty(t, rows)
	require.NoError(t, other.GetBrokenProjectStore().Delete(ctx, entity.BrokenProject{RequestID: "11", Project: "a"}))
	rows, err = index.List(ctx, storage.BrokenProjectRange{AfterRequestID: "10", Limit: 10})
	require.NoError(t, err)
	require.Len(t, rows, 1)
}
