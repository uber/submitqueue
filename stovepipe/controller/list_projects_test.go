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
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/uber-go/tally"
	"github.com/uber/submitqueue/stovepipe/entity"
	"github.com/uber/submitqueue/stovepipe/extension/storage"
	storagemock "github.com/uber/submitqueue/stovepipe/extension/storage/mock"
	"go.uber.org/mock/gomock"
	"go.uber.org/zap"
)

func TestListProjectsPages(t *testing.T) {
	values := []entity.ProjectSummary{
		{Project: "A", RequestID: int64(2), ChangedAtMs: 1000, Version: 1},
		{Project: "a", RequestID: int64(2), Degree: 1, FirstBrokenRequestID: int64(1), BrokenSinceMs: 500, ChangedAtMs: 1000, Version: 1},
		{Project: "b", RequestID: int64(2), ChangedAtMs: 1000, Version: 1},
	}
	for count := 0; count <= len(values); count++ {
		t.Run(fmt.Sprint(count), func(t *testing.T) {
			ctrl := gomock.NewController(t)
			factory := storagemock.NewMockFactory(ctrl)
			stores := storagemock.NewMockStorage(ctrl)
			summaries := storagemock.NewMockProjectSummaryStore(ctrl)
			c := NewListProjectsController(zap.NewNop().Sugar(), tally.NoopScope, factory, []string{"q"})
			factory.EXPECT().For(storage.Config{QueueName: "q"}).Return(stores, nil).AnyTimes()
			stores.EXPECT().GetProjectSummaryStore().Return(summaries).AnyTimes()
			summaries.EXPECT().List(gomock.Any(), storage.ProjectSummaryRange{Limit: 3}).Return(values[:count], nil)
			result, err := c.ListProjects(context.Background(), entity.ListProjectsRequest{Queue: "q", PageSize: 2})
			require.NoError(t, err)
			require.Equal(t, values[:min(count, 2)], result.Projects)
			if count <= 2 {
				require.Empty(t, result.NextPageToken)
				return
			}
			summaries.EXPECT().List(gomock.Any(), storage.ProjectSummaryRange{AfterProject: "a", Limit: 3}).Return(values[2:], nil)
			next, err := c.ListProjects(context.Background(), entity.ListProjectsRequest{Queue: "q", PageSize: 2, PageToken: result.NextPageToken})
			require.NoError(t, err)
			require.Equal(t, values[2:], next.Projects)
			require.Empty(t, next.NextPageToken)
			_, err = c.ListProjects(context.Background(), entity.ListProjectsRequest{Queue: "other", PageToken: result.NextPageToken})
			require.ErrorIs(t, err, ErrInvalidRequest)
		})
	}
}

func TestListProjectsInvalidRequests(t *testing.T) {
	token := func(raw string) string { return base64.RawURLEncoding.EncodeToString([]byte(raw)) }
	for _, req := range []entity.ListProjectsRequest{
		{}, {Queue: "unknown"}, {Queue: "q", PageSize: -1}, {Queue: "q", PageSize: 201},
		{Queue: "q", PageToken: "!"}, {Queue: "q", PageToken: token(`{`)},
		{Queue: "q", PageToken: token(`{"version":2,"queue":"q","after_project":"a"}`)},
		{Queue: "q", PageToken: token(`{"version":1,"queue":"other","after_project":"a"}`)},
		{Queue: "q", PageToken: token(`{"version":1,"queue":"q"}`)},
	} {
		t.Run(fmt.Sprint(req), func(t *testing.T) {
			c := NewListProjectsController(zap.NewNop().Sugar(), tally.NoopScope, nil, []string{"q", "other"})
			_, err := c.ListProjects(context.Background(), req)
			require.ErrorIs(t, err, ErrInvalidRequest)
		})
	}
}

func TestListProjectsReadFailure(t *testing.T) {
	for _, test := range []string{"factory", "list", "invalid summary", "default page size"} {
		t.Run(test, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			factory := storagemock.NewMockFactory(ctrl)
			stores := storagemock.NewMockStorage(ctrl)
			summaries := storagemock.NewMockProjectSummaryStore(ctrl)
			c := NewListProjectsController(zap.NewNop().Sugar(), tally.NoopScope, factory, []string{"q"})
			if test == "factory" {
				factory.EXPECT().For(gomock.Any()).Return(nil, context.Canceled)
			} else {
				factory.EXPECT().For(gomock.Any()).Return(stores, nil)
				stores.EXPECT().GetProjectSummaryStore().Return(summaries)
				if test == "list" {
					summaries.EXPECT().List(gomock.Any(), storage.ProjectSummaryRange{Limit: 51}).Return(nil, context.Canceled)
				} else if test == "invalid summary" {
					summaries.EXPECT().List(gomock.Any(), gomock.Any()).Return([]entity.ProjectSummary{{Project: "p"}}, nil)
				} else {
					summaries.EXPECT().List(gomock.Any(), storage.ProjectSummaryRange{Limit: 51}).Return(nil, nil)
				}
			}
			result, err := c.ListProjects(context.Background(), entity.ListProjectsRequest{Queue: "q"})
			if test == "default page size" {
				require.NoError(t, err)
				require.Empty(t, result.Projects)
			} else if test == "invalid summary" {
				require.Error(t, err)
			} else {
				require.ErrorIs(t, err, context.Canceled)
			}
		})
	}
}
