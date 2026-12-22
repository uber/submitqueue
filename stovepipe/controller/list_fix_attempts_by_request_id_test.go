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

package controller

import (
	"context"
	"encoding/base64"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/uber-go/tally"
	"github.com/uber/submitqueue/stovepipe/entity"
	"github.com/uber/submitqueue/stovepipe/extension/storage"
	storagemock "github.com/uber/submitqueue/stovepipe/extension/storage/mock"
	"go.uber.org/mock/gomock"
)

func TestListFixAttemptsByRequestIDPaging(t *testing.T) {
	ctrl := gomock.NewController(t)
	factory := storagemock.NewMockFactory(ctrl)
	queueStore := storagemock.NewMockStorage(ctrl)
	requestStore := storagemock.NewMockRequestSummaryStore(ctrl)
	fixStore := storagemock.NewMockFixSummaryStore(ctrl)
	factory.EXPECT().For(storage.Config{QueueName: "main"}).Return(queueStore, nil).Times(2)
	queueStore.EXPECT().GetRequestSummaryStore().Return(requestStore).Times(2)
	requestStore.EXPECT().Get(gomock.Any(), int64(12)).Return(entity.RequestSummary{Queue: "main", RequestID: int64(12)}, nil).Times(2)
	queueStore.EXPECT().GetFixSummaryStore().Return(fixStore).Times(2)
	first := entity.FixSummary{RequestID: int64(12), ExecutorID: "repair/a", FixID: "run/1?x=1", SubmittedAtMs: 3}
	next := entity.FixSummary{RequestID: int64(12), ExecutorID: "repair/b", FixID: first.FixID, AvailableAtMs: 5, ChangeURL: "https://example.test/pull/1"}
	fixStore.EXPECT().List(gomock.Any(), int64(12), storage.FixSummaryRange{Limit: 2}).Return([]entity.FixSummary{first, next}, nil)
	fixStore.EXPECT().List(gomock.Any(), int64(12), storage.FixSummaryRange{
		AfterExecutorID: first.ExecutorID, AfterFixID: first.FixID, Limit: 2,
	}).Return([]entity.FixSummary{next}, nil)

	reader := NewListFixAttemptsByRequestIDController(tally.NoopScope, factory, []string{"main", "other"})
	ctx := context.Background()
	req := entity.ListFixAttemptsByRequestIDRequest{Queue: "main", RequestID: int64(12), PageSize: 1}
	page, err := reader.ListFixAttemptsByRequestID(ctx, req)
	require.NoError(t, err)
	require.Equal(t, []entity.FixSummary{first}, page.FixAttempts)
	require.NotEmpty(t, page.NextPageToken)
	token, err := base64.RawURLEncoding.DecodeString(page.NextPageToken)
	require.NoError(t, err)
	require.JSONEq(t, `{"version":1,"queue":"main","request_id":"12","executor_id":"cmVwYWlyL2E=","fix_id":"cnVuLzE/eD0x"}`, string(token))
	req.PageToken = page.NextPageToken
	for _, badScope := range []entity.ListFixAttemptsByRequestIDRequest{
		{Queue: "other", RequestID: int64(12), PageToken: req.PageToken},
		{Queue: "main", RequestID: int64(13), PageToken: req.PageToken},
		{Queue: "main", RequestID: int64(12), PageToken: "!"},
		{Queue: "main", RequestID: int64(12), PageSize: 201},
		{Queue: "not-configured", RequestID: int64(12)},
		{Queue: "main", RequestID: 0},
	} {
		_, err := reader.ListFixAttemptsByRequestID(ctx, badScope)
		require.True(t, IsInvalidRequest(err), "got %v", err)
	}
	page, err = reader.ListFixAttemptsByRequestID(ctx, req)
	require.NoError(t, err)
	require.Equal(t, entity.ListFixAttemptsByRequestIDResult{FixAttempts: []entity.FixSummary{next}}, page)
}

func TestListFixAttemptsByRequestIDEmptyAndUnknown(t *testing.T) {
	for _, tc := range []struct {
		name       string
		requestErr error
	}{
		{name: "known request with no fixes"},
		{name: "unknown request", requestErr: storage.ErrNotFound},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			factory := storagemock.NewMockFactory(ctrl)
			queueStore := storagemock.NewMockStorage(ctrl)
			requestStore := storagemock.NewMockRequestSummaryStore(ctrl)
			factory.EXPECT().For(storage.Config{QueueName: "main"}).Return(queueStore, nil)
			queueStore.EXPECT().GetRequestSummaryStore().Return(requestStore)
			requestStore.EXPECT().Get(gomock.Any(), int64(12)).Return(entity.RequestSummary{Queue: "main", RequestID: int64(12)}, tc.requestErr)
			if tc.requestErr == nil {
				fixStore := storagemock.NewMockFixSummaryStore(ctrl)
				queueStore.EXPECT().GetFixSummaryStore().Return(fixStore)
				fixStore.EXPECT().List(gomock.Any(), int64(12), storage.FixSummaryRange{Limit: 51}).Return(nil, nil)
			}
			reader := NewListFixAttemptsByRequestIDController(tally.NoopScope, factory, []string{"main"})
			result, err := reader.ListFixAttemptsByRequestID(context.Background(), entity.ListFixAttemptsByRequestIDRequest{Queue: "main", RequestID: int64(12)})
			require.ErrorIs(t, err, tc.requestErr)
			require.Empty(t, result.FixAttempts)
			require.Empty(t, result.NextPageToken)
		})
	}
}

func TestListFixAttemptsByRequestIDSkipsMalformedIdentity(t *testing.T) {
	ctrl := gomock.NewController(t)
	factory := storagemock.NewMockFactory(ctrl)
	queueStore := storagemock.NewMockStorage(ctrl)
	requestStore := storagemock.NewMockRequestSummaryStore(ctrl)
	fixStore := storagemock.NewMockFixSummaryStore(ctrl)
	factory.EXPECT().For(storage.Config{QueueName: "main"}).Return(queueStore, nil).Times(2)
	queueStore.EXPECT().GetRequestSummaryStore().Return(requestStore).Times(2)
	requestStore.EXPECT().Get(gomock.Any(), int64(12)).Return(entity.RequestSummary{Queue: "main", RequestID: int64(12)}, nil).Times(2)
	queueStore.EXPECT().GetFixSummaryStore().Return(fixStore).Times(2)

	malformed := entity.FixSummary{RequestID: int64(12), ExecutorID: "a/\xff", FixID: "old", SubmittedAtMs: 3}
	valid := entity.FixSummary{RequestID: int64(12), ExecutorID: "b", FixID: "retained", SubmittedAtMs: 3}
	fixStore.EXPECT().List(gomock.Any(), int64(12), storage.FixSummaryRange{Limit: 2}).Return([]entity.FixSummary{malformed, valid}, nil)
	fixStore.EXPECT().List(gomock.Any(), int64(12), storage.FixSummaryRange{
		AfterExecutorID: malformed.ExecutorID, AfterFixID: malformed.FixID, Limit: 2,
	}).Return([]entity.FixSummary{valid}, nil)

	reader := NewListFixAttemptsByRequestIDController(tally.NoopScope, factory, []string{"main"})
	ctx := context.Background()
	req := entity.ListFixAttemptsByRequestIDRequest{Queue: "main", RequestID: int64(12), PageSize: 1}
	first, err := reader.ListFixAttemptsByRequestID(ctx, req)
	require.NoError(t, err)
	require.Empty(t, first.FixAttempts)
	require.NotEmpty(t, first.NextPageToken)
	req.PageToken = first.NextPageToken
	second, err := reader.ListFixAttemptsByRequestID(ctx, req)
	require.NoError(t, err)
	require.Equal(t, entity.ListFixAttemptsByRequestIDResult{FixAttempts: []entity.FixSummary{valid}}, second)
}
