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
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/uber-go/tally"
	"github.com/uber/submitqueue/stovepipe/entity"
	"github.com/uber/submitqueue/stovepipe/extension/storage"
	storagemock "github.com/uber/submitqueue/stovepipe/extension/storage/mock"
	"go.uber.org/mock/gomock"
	"go.uber.org/zap"
)

const brokenProjectListQueue = "queue/main"

type brokenProjectListFixture struct {
	controller ListBrokenProjectsController
	factory    *storagemock.MockFactory
	stores     *storagemock.MockStorage
	broken     *storagemock.MockBrokenProjectStore
	summaries  *storagemock.MockProjectSummaryStore
}

func newBrokenProjectListFixture(t *testing.T) brokenProjectListFixture {
	t.Helper()
	ctrl := gomock.NewController(t)
	f := brokenProjectListFixture{
		factory: storagemock.NewMockFactory(ctrl), stores: storagemock.NewMockStorage(ctrl),
		broken: storagemock.NewMockBrokenProjectStore(ctrl), summaries: storagemock.NewMockProjectSummaryStore(ctrl),
	}
	f.controller = NewListBrokenProjectsController(zap.NewNop().Sugar(), tally.NoopScope, f.factory, []string{brokenProjectListQueue})
	f.stores.EXPECT().GetBrokenProjectStore().Return(f.broken).AnyTimes()
	f.stores.EXPECT().GetProjectSummaryStore().Return(f.summaries).AnyTimes()
	return f
}

func summaryForBrokenProject(entry entity.BrokenProject) entity.ProjectSummary {
	return entity.ProjectSummary{Project: entry.Project, Degree: 0.5, RequestID: int64(3), ChangedAtMs: 2000,
		FirstBrokenRequestID: entry.FirstBrokenRequestID, BrokenSinceMs: 1000, Version: 2}
}

func TestListBrokenProjectsBoundedPages(t *testing.T) {
	entries := []entity.BrokenProject{{Project: "a", FirstBrokenRequestID: int64(1)}, {Project: "b", FirstBrokenRequestID: int64(1)}, {Project: "c", FirstBrokenRequestID: int64(2)}}
	for count := range 4 {
		t.Run(fmt.Sprint(count), func(t *testing.T) {
			f := newBrokenProjectListFixture(t)
			f.factory.EXPECT().For(storage.Config{QueueName: brokenProjectListQueue}).Return(f.stores, nil)
			f.broken.EXPECT().List(gomock.Any(), storage.BrokenProjectRange{Limit: 3}).Return(entries[:count], nil)
			expected := make([]entity.ProjectSummary, 0)
			for _, entry := range entries[:min(count, 2)] {
				summary := summaryForBrokenProject(entry)
				f.summaries.EXPECT().Get(gomock.Any(), entry.Project).Return(summary, nil)
				expected = append(expected, summary)
			}
			got, err := f.controller.ListBrokenProjects(context.Background(), entity.ListBrokenProjectsRequest{Queue: brokenProjectListQueue, PageSize: 2})
			require.NoError(t, err)
			require.Equal(t, expected, got.Projects)
			if count <= 2 {
				require.Empty(t, got.NextPageToken)
			} else {
				token, err := decodeBrokenProjectsPageToken(got.NextPageToken)
				require.NoError(t, err)
				require.Equal(t, brokenProjectsPageToken{Version: 1, Queue: brokenProjectListQueue, LastProject: "b"}, token)
			}
		})
	}
}

func TestListBrokenProjectsFillsPastStaleEntriesAndResumes(t *testing.T) {
	f := newBrokenProjectListFixture(t)
	entries := []entity.BrokenProject{{Project: "a", FirstBrokenRequestID: int64(1)}, {Project: "b", FirstBrokenRequestID: int64(1)}, {Project: "c", FirstBrokenRequestID: int64(1)}, {Project: "d", FirstBrokenRequestID: int64(2)}, {Project: "e", FirstBrokenRequestID: int64(2)}}
	f.factory.EXPECT().For(storage.Config{QueueName: brokenProjectListQueue}).Return(f.stores, nil).Times(2)
	gomock.InOrder(
		f.broken.EXPECT().List(gomock.Any(), storage.BrokenProjectRange{Limit: 3}).Return(entries[:3], nil),
		f.broken.EXPECT().List(gomock.Any(), storage.BrokenProjectRange{AfterProject: "b", Limit: 2}).Return(entries[2:4], nil),
		f.broken.EXPECT().List(gomock.Any(), storage.BrokenProjectRange{AfterProject: "c", Limit: 2}).Return(entries[3:], nil),
		f.broken.EXPECT().List(gomock.Any(), storage.BrokenProjectRange{AfterProject: "d", Limit: 3}).Return(entries[4:], nil),
	)
	for _, entry := range entries {
		summary := summaryForBrokenProject(entry)
		if entry.Project == "b" {
			summary.Degree = entity.DegreeGreen
			summary.FirstBrokenRequestID = int64(0)
			summary.BrokenSinceMs = 0
		}
		if entry.Project == "c" {
			summary.FirstBrokenRequestID = int64(2)
		}
		f.summaries.EXPECT().Get(gomock.Any(), entry.Project).Return(summary, nil)
	}
	first, err := f.controller.ListBrokenProjects(context.Background(), entity.ListBrokenProjectsRequest{Queue: brokenProjectListQueue, PageSize: 2})
	require.NoError(t, err)
	require.Equal(t, []entity.ProjectSummary{summaryForBrokenProject(entries[0]), summaryForBrokenProject(entries[3])}, first.Projects)
	require.NotEmpty(t, first.NextPageToken)
	second, err := f.controller.ListBrokenProjects(context.Background(), entity.ListBrokenProjectsRequest{Queue: brokenProjectListQueue, PageSize: 2, PageToken: first.NextPageToken})
	require.NoError(t, err)
	require.Equal(t, []entity.ProjectSummary{summaryForBrokenProject(entries[4])}, second.Projects)
	require.Empty(t, second.NextPageToken)
}

func TestListBrokenProjectsInspectionBudget(t *testing.T) {
	for _, test := range []struct {
		total       int
		firstBroken bool
	}{{500, false}, {501, false}, {500, true}, {501, true}} {
		t.Run(fmt.Sprintf("%d/%t", test.total, test.firstBroken), func(t *testing.T) {
			f := newBrokenProjectListFixture(t)
			entries := make([]entity.BrokenProject, test.total)
			for i := range entries {
				entries[i] = entity.BrokenProject{Project: fmt.Sprintf("p%04d", i), FirstBrokenRequestID: int64(1)}
			}
			calls := 1
			if test.total > 500 {
				calls++
			}
			f.factory.EXPECT().For(storage.Config{QueueName: brokenProjectListQueue}).Return(f.stores, nil).Times(calls)
			inspected := 0
			f.broken.EXPECT().List(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, bounds storage.BrokenProjectRange) ([]entity.BrokenProject, error) {
				after := ""
				if inspected > 0 {
					after = entries[inspected-1].Project
				}
				require.Equal(t, after, bounds.AfterProject)
				require.Positive(t, bounds.Limit)
				require.LessOrEqual(t, bounds.Limit, 51)
				return entries[inspected:min(len(entries), inspected+bounds.Limit)], nil
			}).AnyTimes()
			f.summaries.EXPECT().Get(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, project string) (entity.ProjectSummary, error) {
				entry := entries[inspected]
				require.Equal(t, entry.Project, project)
				summary := summaryForBrokenProject(entry)
				if inspected != 500 && !(test.firstBroken && inspected == 0) {
					summary.Degree = 0
					summary.FirstBrokenRequestID = int64(0)
					summary.BrokenSinceMs = 0
				}
				inspected++
				return summary, nil
			}).Times(test.total)
			page, err := f.controller.ListBrokenProjects(context.Background(), entity.ListBrokenProjectsRequest{Queue: brokenProjectListQueue})
			require.NoError(t, err)
			require.Equal(t, 500, inspected)
			if test.firstBroken {
				require.Equal(t, []entity.ProjectSummary{summaryForBrokenProject(entries[0])}, page.Projects)
			} else {
				require.Empty(t, page.Projects)
			}
			if test.total == 500 {
				require.Empty(t, page.NextPageToken)
				return
			}
			token, err := decodeBrokenProjectsPageToken(page.NextPageToken)
			require.NoError(t, err)
			require.Equal(t, entries[499].Project, token.LastProject)
			next, err := f.controller.ListBrokenProjects(context.Background(), entity.ListBrokenProjectsRequest{Queue: brokenProjectListQueue, PageToken: page.NextPageToken})
			require.NoError(t, err)
			require.Equal(t, []entity.ProjectSummary{summaryForBrokenProject(entries[500])}, next.Projects)
			require.Empty(t, next.NextPageToken)
		})
	}
}

func TestListBrokenProjectsErrorsDiscardPartialResults(t *testing.T) {
	for _, point := range []string{"factory", "index", "summary", "missing summary", "wrong identity", "invalid summary", "canceled"} {
		t.Run(point, func(t *testing.T) {
			f := newBrokenProjectListFixture(t)
			dependencyErr := assert.AnError
			if point == "factory" {
				f.factory.EXPECT().For(storage.Config{QueueName: brokenProjectListQueue}).Return(nil, dependencyErr)
			} else {
				f.factory.EXPECT().For(storage.Config{QueueName: brokenProjectListQueue}).Return(f.stores, nil)
				first := entity.BrokenProject{Project: "a", FirstBrokenRequestID: int64(1)}
				second := entity.BrokenProject{Project: "b", FirstBrokenRequestID: int64(1)}
				entries := []entity.BrokenProject{first, second}
				if point == "index" {
					entries = append(entries, entity.BrokenProject{Project: "c", FirstBrokenRequestID: int64(1)})
				}
				f.broken.EXPECT().List(gomock.Any(), storage.BrokenProjectRange{Limit: 3}).Return(entries, nil)
				firstSummary := summaryForBrokenProject(first)
				if point == "index" {
					firstSummary.Degree = 0
					firstSummary.FirstBrokenRequestID = int64(0)
					firstSummary.BrokenSinceMs = 0
				}
				f.summaries.EXPECT().Get(gomock.Any(), "a").Return(firstSummary, nil)
				if point == "index" {
					f.broken.EXPECT().List(gomock.Any(), storage.BrokenProjectRange{AfterProject: "b", Limit: 2}).Return(nil, dependencyErr)
					f.summaries.EXPECT().Get(gomock.Any(), "b").Return(summaryForBrokenProject(second), nil)
				} else {
					summary := summaryForBrokenProject(second)
					switch point {
					case "missing summary":
						dependencyErr = storage.ErrNotFound
					case "canceled":
						dependencyErr = context.Canceled
					case "wrong identity":
						summary.Project = "other"
					case "invalid summary":
						summary.Degree = 2
					}
					if point == "wrong identity" || point == "invalid summary" {
						f.summaries.EXPECT().Get(gomock.Any(), "b").Return(summary, nil)
					} else {
						f.summaries.EXPECT().Get(gomock.Any(), "b").Return(entity.ProjectSummary{}, dependencyErr)
					}
				}
			}
			result, err := f.controller.ListBrokenProjects(context.Background(), entity.ListBrokenProjectsRequest{Queue: brokenProjectListQueue, PageSize: 2})
			require.Error(t, err)
			if point != "wrong identity" && point != "invalid summary" {
				require.ErrorIs(t, err, dependencyErr)
			}
			require.False(t, IsInvalidRequest(err))
			require.Empty(t, result)
		})
	}
}

func TestListBrokenProjectsRejectsInvalidInput(t *testing.T) {
	valid := brokenProjectsPageToken{Version: 1, Queue: brokenProjectListQueue, LastProject: "p"}
	for _, test := range []struct {
		name    string
		request entity.ListBrokenProjectsRequest
		change  func(*brokenProjectsPageToken)
	}{
		{name: "missing queue"},
		{name: "unknown queue", request: entity.ListBrokenProjectsRequest{Queue: "other"}},
		{name: "negative size", request: entity.ListBrokenProjectsRequest{Queue: brokenProjectListQueue, PageSize: -1}},
		{name: "oversized page", request: entity.ListBrokenProjectsRequest{Queue: brokenProjectListQueue, PageSize: 201}},
		{name: "encoding", request: entity.ListBrokenProjectsRequest{Queue: brokenProjectListQueue, PageToken: "%"}},
		{name: "JSON", request: entity.ListBrokenProjectsRequest{Queue: brokenProjectListQueue, PageToken: base64.RawURLEncoding.EncodeToString([]byte("bad"))}},
		{name: "version", change: func(p *brokenProjectsPageToken) { p.Version++ }},
		{name: "empty queue", change: func(p *brokenProjectsPageToken) { p.Queue = "" }},
		{name: "wrong queue", change: func(p *brokenProjectsPageToken) { p.Queue = "other" }},
		{name: "empty cursor", change: func(p *brokenProjectsPageToken) { p.LastProject = "" }},
		{name: "oversized cursor", change: func(p *brokenProjectsPageToken) { p.LastProject = strings.Repeat("p", 1021) }},
		{name: "other API token", request: entity.ListBrokenProjectsRequest{Queue: brokenProjectListQueue, PageToken: base64.RawURLEncoding.EncodeToString([]byte(`{"version":1,"queue":"queue/main","last_task_id":"p"}`))}},
	} {
		t.Run(test.name, func(t *testing.T) {
			request := test.request
			if test.change != nil {
				token := valid
				test.change(&token)
				var err error
				request.PageToken, err = encodeBrokenProjectsPageToken(token)
				require.NoError(t, err)
				request.Queue = brokenProjectListQueue
			}
			f := newBrokenProjectListFixture(t)
			_, err := f.controller.ListBrokenProjects(context.Background(), request)
			require.True(t, IsInvalidRequest(err))
		})
	}
}

func TestBrokenProjectsRangeAndOpaqueKeys(t *testing.T) {
	for _, test := range []struct {
		size  int32
		limit int
	}{{0, 51}, {1, 2}, {200, 201}} {
		bounds, err := resolveBrokenProjectRange(entity.ListBrokenProjectsRequest{PageSize: test.size})
		require.NoError(t, err)
		require.Equal(t, storage.BrokenProjectRange{Limit: test.limit}, bounds)
	}
	for _, project := range []string{"p ", "a\x00b", "😀", strings.Repeat("p", 1020)} {
		token, err := encodeBrokenProjectsPageToken(brokenProjectsPageToken{Version: 1, Queue: brokenProjectListQueue, LastProject: project})
		require.NoError(t, err)
		bounds, err := resolveBrokenProjectRange(entity.ListBrokenProjectsRequest{Queue: brokenProjectListQueue, PageToken: token})
		require.NoError(t, err)
		require.Equal(t, project, bounds.AfterProject)
	}
}
