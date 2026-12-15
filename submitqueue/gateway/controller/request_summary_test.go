// Copyright (c) 2025 Uber Technologies, Inc.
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
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/uber-go/tally"
	"github.com/uber/submitqueue/platform/base/change"
	"github.com/uber/submitqueue/platform/base/change/identity"
	changemock "github.com/uber/submitqueue/platform/base/change/mock"
	"github.com/uber/submitqueue/platform/errs"
	"github.com/uber/submitqueue/submitqueue/entity"
	basestorage "github.com/uber/submitqueue/submitqueue/extension/storage"
	storagemock "github.com/uber/submitqueue/submitqueue/extension/storage/mock"
	"go.uber.org/mock/gomock"
	"go.uber.org/zap"
)

const exactReadReviewURI = change.ReviewURI("phab://review.example.com/D1")
const exactReadChangeURI = "phab://review.example.com/D1/1?hint=A%2fB"

func TestGetRequestSummaryByID(t *testing.T) {
	ctrl := gomock.NewController(t)
	summaryStore := storagemock.NewMockRequestSummaryStore(ctrl)
	uriStore := storagemock.NewMockRequestURIStore(ctrl)
	summaryStore.EXPECT().Get(gomock.Any(), "1").Return(entity.RequestSummary{
		RequestID:    "1",
		Queue:        "test-queue",
		ChangeURIs:   []string{"github://uber/repo/pull/1/abc"},
		ReceivedAtMs: 100,
		Status:       entity.RequestStatusValidating,
		LastError:    "boom",
		Metadata:     map[string]string{"k": "v"},
	}, nil)

	controller := NewRequestSummaryController(zap.NewNop().Sugar(), tally.NoopScope, readModelFactory(ctrl, summaryStore, nil, uriStore), identity.Builtins())
	summary, err := controller.GetRequestSummaryByID(context.Background(), entity.GetRequestSummaryByIDRequest{ID: "1", Queue: "test-queue"})

	require.NoError(t, err)
	assert.Equal(t, "1", summary.RequestID)
	assert.Equal(t, "test-queue", summary.Queue)
	assert.Equal(t, []string{"github://uber/repo/pull/1/abc"}, summary.ChangeURIs)
	assert.Equal(t, int64(100), summary.ReceivedAtMs)
	assert.Equal(t, entity.RequestStatusValidating, summary.Status)
	assert.Equal(t, "boom", summary.LastError)
	assert.Equal(t, map[string]string{"k": "v"}, summary.Metadata)
}

func TestGetRequestSummaryByChangeURI(t *testing.T) {
	ctrl := gomock.NewController(t)
	summaryStore := storagemock.NewMockRequestSummaryStore(ctrl)
	uriStore := storagemock.NewMockRequestURIStore(ctrl)
	uriStore.EXPECT().ListByChangeURI(gomock.Any(), exactReadReviewURI, exactReadChangeURI, basestorage.RequestReceiptCursor{}, 101).Return([]entity.RequestURI{
		{ReviewURI: exactReadReviewURI, ChangeURI: exactReadChangeURI, ReceivedAtMs: 200, RequestID: "2"},
		{ReviewURI: exactReadReviewURI, ChangeURI: exactReadChangeURI, ReceivedAtMs: 100, RequestID: "1"},
	}, nil)
	summaryStore.EXPECT().Get(gomock.Any(), "2").Return(entity.RequestSummary{RequestID: "2", ReceivedAtMs: 200, Status: entity.RequestStatusLanded, ChangeURIs: []string{}}, nil)
	summaryStore.EXPECT().Get(gomock.Any(), "1").Return(entity.RequestSummary{RequestID: "1", ReceivedAtMs: 100, Status: entity.RequestStatusError, ChangeURIs: []string{}}, nil)

	controller := NewRequestSummaryController(zap.NewNop().Sugar(), tally.NoopScope, readModelFactory(ctrl, summaryStore, nil, uriStore), identity.Builtins())
	summaries, err := controller.GetRequestSummaryByChangeURI(context.Background(), entity.GetRequestSummaryByChangeURIRequest{ChangeURI: exactReadChangeURI, Queue: "queue"})

	require.NoError(t, err)
	require.Len(t, summaries, 2)
	assert.Equal(t, []string{"2", "1"}, []string{summaries[0].RequestID, summaries[1].RequestID})
}

func TestExactChangeReadersUseRegisteredGrammar(t *testing.T) {
	ctrl := gomock.NewController(t)
	parser := changemock.NewMockURIParser(ctrl)
	summaryStore := storagemock.NewMockRequestSummaryStore(ctrl)
	logStore := storagemock.NewMockRequestLogStore(ctrl)
	uriStore := storagemock.NewMockRequestURIStore(ctrl)
	factory := readModelFactory(ctrl, summaryStore, logStore, uriStore)
	const original = "custom://review.example.com/v/13/r/4?hint=A%2fB"
	const review = change.ReviewURI("custom://review.example.com/r/4")
	parsed, err := change.NewIdentity(original, review)
	require.NoError(t, err)
	parser.EXPECT().ParseURI(original).Return(parsed, nil).Times(2)
	uriStore.EXPECT().ListByChangeURI(gomock.Any(), review, original, basestorage.RequestReceiptCursor{}, 101).Return(nil, nil).Times(2)
	summary := NewRequestSummaryController(zap.NewNop().Sugar(), tally.NoopScope, factory, parser)
	history := NewRequestHistoryController(zap.NewNop().Sugar(), tally.NoopScope, factory, parser)
	_, err = summary.GetRequestSummaryByChangeURI(context.Background(), entity.GetRequestSummaryByChangeURIRequest{ChangeURI: original, Queue: "queue"})
	require.True(t, IsRequestNotFound(err))
	_, err = history.GetRequestHistoryByChangeURI(context.Background(), entity.GetRequestHistoryByChangeURIRequest{ChangeURI: original, Queue: "queue"})
	require.True(t, IsRequestNotFound(err))
}

func TestStatusErrors(t *testing.T) {
	backendErr := fmt.Errorf("backend down")
	tests := []struct {
		name         string
		call         func(RequestSummaryController) error
		setup        func(*storagemock.MockRequestSummaryStore, *storagemock.MockRequestURIStore)
		wantInvalid  bool
		wantNotFound bool
		wantTooMany  bool
		wantInternal bool
		wantUser     bool
	}{
		{
			name: "empty sqid",
			call: func(c RequestSummaryController) error {
				_, err := c.GetRequestSummaryByID(context.Background(), entity.GetRequestSummaryByIDRequest{})
				return err
			},
			wantInvalid: true,
			wantUser:    true,
		},
		{
			name: "prefixed sqid",
			call: func(c RequestSummaryController) error {
				_, err := c.GetRequestSummaryByID(context.Background(), entity.GetRequestSummaryByIDRequest{ID: "request.1", Queue: "queue"})
				return err
			},
			wantInvalid: true,
			wantUser:    true,
		},
		{
			name: "empty change URI",
			call: func(c RequestSummaryController) error {
				_, err := c.GetRequestSummaryByChangeURI(context.Background(), entity.GetRequestSummaryByChangeURIRequest{})
				return err
			},
			wantInvalid: true,
			wantUser:    true,
		},
		{
			name: "sqid not found",
			setup: func(summaryStore *storagemock.MockRequestSummaryStore, _ *storagemock.MockRequestURIStore) {
				summaryStore.EXPECT().Get(gomock.Any(), "1").Return(entity.RequestSummary{}, basestorage.ErrNotFound)
			},
			call: func(c RequestSummaryController) error {
				_, err := c.GetRequestSummaryByID(context.Background(), entity.GetRequestSummaryByIDRequest{ID: "1", Queue: "missing"})
				return err
			},
			wantNotFound: true,
			wantUser:     true,
		},
		{
			name: "sqid still accepting",
			setup: func(summaryStore *storagemock.MockRequestSummaryStore, _ *storagemock.MockRequestURIStore) {
				summaryStore.EXPECT().Get(gomock.Any(), "1").Return(entity.RequestSummary{
					RequestID: "1",
					Status:    entity.RequestStatusAccepting,
				}, nil)
			},
			call: func(c RequestSummaryController) error {
				_, err := c.GetRequestSummaryByID(context.Background(), entity.GetRequestSummaryByIDRequest{ID: "1", Queue: "queue"})
				return err
			},
			wantNotFound: true,
			wantUser:     true,
		},
		{
			name: "sqid storage failure",
			setup: func(summaryStore *storagemock.MockRequestSummaryStore, _ *storagemock.MockRequestURIStore) {
				summaryStore.EXPECT().Get(gomock.Any(), "1").Return(entity.RequestSummary{}, backendErr)
			},
			call: func(c RequestSummaryController) error {
				_, err := c.GetRequestSummaryByID(context.Background(), entity.GetRequestSummaryByIDRequest{ID: "1", Queue: "queue"})
				return err
			},
		},
		{
			name: "unregistered Change URI is a miss without a storage lookup",
			call: func(c RequestSummaryController) error {
				_, err := c.GetRequestSummaryByChangeURI(context.Background(), entity.GetRequestSummaryByChangeURIRequest{ChangeURI: "unregistered://review.example.com/D1/1", Queue: "queue"})
				return err
			},
			wantNotFound: true,
			wantUser:     true,
		},
		{
			name: "change URI not found",
			setup: func(_ *storagemock.MockRequestSummaryStore, uriStore *storagemock.MockRequestURIStore) {
				uriStore.EXPECT().ListByChangeURI(gomock.Any(), exactReadReviewURI, exactReadChangeURI, basestorage.RequestReceiptCursor{}, 101).Return([]entity.RequestURI{}, nil)
			},
			call: func(c RequestSummaryController) error {
				_, err := c.GetRequestSummaryByChangeURI(context.Background(), entity.GetRequestSummaryByChangeURIRequest{ChangeURI: exactReadChangeURI, Queue: "queue"})
				return err
			},
			wantNotFound: true,
			wantUser:     true,
		},
		{
			name: "too many change matches",
			setup: func(_ *storagemock.MockRequestSummaryStore, uriStore *storagemock.MockRequestURIStore) {
				uriStore.EXPECT().ListByChangeURI(gomock.Any(), exactReadReviewURI, exactReadChangeURI, basestorage.RequestReceiptCursor{}, 101).Return(make([]entity.RequestURI, 101), nil)
			},
			call: func(c RequestSummaryController) error {
				_, err := c.GetRequestSummaryByChangeURI(context.Background(), entity.GetRequestSummaryByChangeURIRequest{ChangeURI: exactReadChangeURI, Queue: "queue"})
				return err
			},
			wantTooMany: true,
			wantUser:    true,
		},
		{
			name: "mapped summary missing",
			setup: func(summaryStore *storagemock.MockRequestSummaryStore, uriStore *storagemock.MockRequestURIStore) {
				uriStore.EXPECT().ListByChangeURI(gomock.Any(), exactReadReviewURI, exactReadChangeURI, basestorage.RequestReceiptCursor{}, 101).Return([]entity.RequestURI{{RequestID: "1"}}, nil)
				summaryStore.EXPECT().Get(gomock.Any(), "1").Return(entity.RequestSummary{}, basestorage.ErrNotFound)
			},
			call: func(c RequestSummaryController) error {
				_, err := c.GetRequestSummaryByChangeURI(context.Background(), entity.GetRequestSummaryByChangeURIRequest{ChangeURI: exactReadChangeURI, Queue: "queue"})
				return err
			},
			wantInternal: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			summaryStore := storagemock.NewMockRequestSummaryStore(ctrl)
			uriStore := storagemock.NewMockRequestURIStore(ctrl)
			if tt.setup != nil {
				tt.setup(summaryStore, uriStore)
			}
			controller := NewRequestSummaryController(zap.NewNop().Sugar(), tally.NoopScope, readModelFactory(ctrl, summaryStore, nil, uriStore), identity.Builtins())

			err := tt.call(controller)

			require.Error(t, err)
			if tt.wantInvalid {
				assert.True(t, IsInvalidRequest(err))
			}
			assert.Equal(t, tt.wantNotFound, IsRequestNotFound(err))
			assert.Equal(t, tt.wantTooMany, IsTooManyChangeRequests(err))
			assert.Equal(t, tt.wantInternal, IsInternalConsistency(err))
			assert.Equal(t, tt.wantUser, errs.IsUserError(err))
		})
	}
}
