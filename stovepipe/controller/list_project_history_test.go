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
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/uber-go/tally"
	"github.com/uber/submitqueue/stovepipe/entity"
	"github.com/uber/submitqueue/stovepipe/extension/storage"
	storagemock "github.com/uber/submitqueue/stovepipe/extension/storage/mock"
	"go.uber.org/mock/gomock"
	"go.uber.org/zap"
)

type projectHistoryFixture struct {
	c        *listProjectHistoryController
	requests *storagemock.MockRequestAcceptanceStore
	logs     *storagemock.MockProjectLogStore
}

func newProjectHistoryFixture(t *testing.T) projectHistoryFixture {
	t.Helper()
	mocks := gomock.NewController(t)
	factory := storagemock.NewMockFactory(mocks)
	store := storagemock.NewMockStorage(mocks)
	f := projectHistoryFixture{
		c:        NewListProjectHistoryController(zap.NewNop().Sugar(), tally.NoopScope, factory, []string{"queue"}).(*listProjectHistoryController),
		requests: storagemock.NewMockRequestAcceptanceStore(mocks),
		logs:     storagemock.NewMockProjectLogStore(mocks),
	}
	f.c.now = func() time.Time { return time.UnixMilli(1000) }
	factory.EXPECT().For(storage.Config{QueueName: "queue"}).Return(store, nil).AnyTimes()
	store.EXPECT().GetRequestAcceptanceStore().Return(f.requests).AnyTimes()
	store.EXPECT().GetProjectLogStore().Return(f.logs).AnyTimes()
	return f
}

func TestProjectHistoryPagination(t *testing.T) {
	f := newProjectHistoryFixture(t)
	requests := []entity.RequestAcceptance{
		{Queue: "queue", RequestID: "3", AcceptedAtMs: 300},
		{Queue: "queue", RequestID: "2", AcceptedAtMs: 200},
		{Queue: "queue", RequestID: "1", AcceptedAtMs: 100},
	}
	logs := []entity.ProjectLog{
		{Project: "service", RequestID: "3", TimestampMs: 10, StateSource: entity.ProjectStateSourceBaselineUnchanged, FirstBrokenRequestID: "1", BrokenSinceMs: 20},
		{Project: "service", RequestID: "2", Degree: 0.5, TimestampMs: 30, StateSource: entity.ProjectStateSourceFact, FirstBrokenRequestID: "1", BrokenSinceMs: 20},
		{Project: "service", RequestID: "1", Degree: 0.5, TimestampMs: 20, StateSource: entity.ProjectStateSourceFact, FirstBrokenRequestID: "1", BrokenSinceMs: 20},
	}
	f.requests.EXPECT().List(gomock.Any(), storage.RequestAcceptanceRange{AcceptedBeforeMs: 1000, Limit: 3}).Return(requests, nil)
	for _, log := range logs {
		f.logs.EXPECT().Get(gomock.Any(), "service", log.RequestID).Return(log, nil)
	}
	req := entity.ListProjectHistoryRequest{Queue: "queue", Project: "service", PageSize: 2}
	first, err := f.c.ListProjectHistory(context.Background(), req)
	require.NoError(t, err)
	require.Equal(t, logs[:2], first.Entries)
	require.NotEmpty(t, first.NextPageToken)
	require.EqualValues(t, 0, first.AcceptedAtOrAfterMs)
	require.EqualValues(t, 1000, first.AcceptedBeforeMs)
	f.c.now = func() time.Time { return time.UnixMilli(2000) }
	f.requests.EXPECT().List(gomock.Any(), storage.RequestAcceptanceRange{AcceptedBeforeMs: 1000, Before: storage.RequestAcceptanceCursor{AcceptedAtMs: 200, RequestID: "2"}, Limit: 3}).Return(requests[2:], nil)
	req.PageToken = first.NextPageToken
	last, err := f.c.ListProjectHistory(context.Background(), req)
	require.NoError(t, err)
	require.Equal(t, logs[2:], last.Entries)
	require.Empty(t, last.NextPageToken)
	require.EqualValues(t, 1000, last.AcceptedBeforeMs)
}

func TestProjectHistoryBoundsSkippedRequests(t *testing.T) {
	for _, project := range []string{"service", ""} {
		for _, count := range []int{0, 50, 51, 200, 201, 401} {
			t.Run(fmt.Sprintf("%s/%d", project, count), func(t *testing.T) {
				f := newProjectHistoryFixture(t)
				requests := make([]entity.RequestAcceptance, count)
				for i := range requests {
					requests[i] = entity.RequestAcceptance{Queue: "queue", RequestID: strconv.Itoa(900 - i), AcceptedAtMs: int64(900 - i)}
				}
				f.requests.EXPECT().List(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, bounds storage.RequestAcceptanceRange) ([]entity.RequestAcceptance, error) {
					start := 0
					if bounds.Before.AcceptedAtMs > 0 {
						start = 901 - int(bounds.Before.AcceptedAtMs)
					}
					return requests[start:min(start+bounds.Limit, len(requests))], nil
				}).AnyTimes()
				lastID := strconv.Itoa(901 - count)
				log := entity.ProjectLog{Project: "service", RequestID: lastID, TimestampMs: 2000, StateSource: entity.ProjectStateSourceRepositoryGreen}
				if project != "" {
					f.logs.EXPECT().Get(gomock.Any(), project, gomock.Any()).DoAndReturn(func(_ context.Context, _ string, requestID string) (entity.ProjectLog, error) {
						if requestID == lastID {
							return log, nil
						}
						return entity.ProjectLog{}, storage.ErrNotFound
					}).Times(count)
				} else {
					f.logs.EXPECT().List(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, requestID string, _ storage.ProjectLogRange) ([]entity.ProjectLog, error) {
						if requestID == lastID {
							return []entity.ProjectLog{log}, nil
						}
						return nil, nil
					}).Times(count)
				}
				req := entity.ListProjectHistoryRequest{Queue: "queue", Project: project}
				var found []entity.ProjectLog
				for calls := 0; ; calls++ {
					require.LessOrEqual(t, calls, count/maxProjectHistoryRequests)
					page, err := f.c.ListProjectHistory(context.Background(), req)
					require.NoError(t, err)
					found = append(found, page.Entries...)
					if page.NextPageToken == "" {
						break
					}
					require.Empty(t, page.Entries)
					req.PageToken = page.NextPageToken
				}
				if count == 0 {
					require.Empty(t, found)
				} else {
					require.Equal(t, []entity.ProjectLog{log}, found)
				}
			})
		}
	}
}

func TestProjectHistoryAllProjectsPagination(t *testing.T) {
	for _, pageSize := range []int32{1, 2, maxListPageSize} {
		t.Run(strconv.Itoa(int(pageSize)), func(t *testing.T) {
			f := newProjectHistoryFixture(t)
			requests := []entity.RequestAcceptance{{Queue: "queue", RequestID: "3", AcceptedAtMs: 300}, {Queue: "queue", RequestID: "2", AcceptedAtMs: 300}, {Queue: "queue", RequestID: "1", AcceptedAtMs: 100}}
			logs := map[string][]entity.ProjectLog{}
			for _, project := range []string{"A", "a", "b"} {
				logs["3"] = append(logs["3"], entity.ProjectLog{Project: project, RequestID: "3", TimestampMs: 1, StateSource: entity.ProjectStateSourceFact})
			}
			for i := range 205 {
				logs["1"] = append(logs["1"], entity.ProjectLog{Project: fmt.Sprintf("p%03d", i), RequestID: "1", TimestampMs: 2000, StateSource: entity.ProjectStateSourceFact})
			}
			f.requests.EXPECT().List(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, bounds storage.RequestAcceptanceRange) ([]entity.RequestAcceptance, error) {
				var rows []entity.RequestAcceptance
				for _, request := range requests {
					if bounds.Before.RequestID == "" || request.AcceptedAtMs < bounds.Before.AcceptedAtMs || (request.AcceptedAtMs == bounds.Before.AcceptedAtMs && request.RequestID < bounds.Before.RequestID) {
						rows = append(rows, request)
					}
				}
				return rows[:min(len(rows), bounds.Limit)], nil
			}).AnyTimes()
			f.logs.EXPECT().List(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, requestID string, bounds storage.ProjectLogRange) ([]entity.ProjectLog, error) {
				var rows []entity.ProjectLog
				for _, log := range logs[requestID] {
					if log.Project > bounds.AfterProject {
						rows = append(rows, log)
					}
				}
				return rows[:min(len(rows), bounds.Limit)], nil
			}).AnyTimes()
			var want, got []entity.ProjectLog
			for _, request := range requests {
				want = append(want, logs[request.RequestID]...)
			}
			req := entity.ListProjectHistoryRequest{Queue: "queue", PageSize: pageSize}
			for calls := 0; ; calls++ {
				require.Less(t, calls, len(want)+1)
				page, err := f.c.ListProjectHistory(context.Background(), req)
				require.NoError(t, err)
				require.LessOrEqual(t, len(page.Entries), int(pageSize))
				got = append(got, page.Entries...)
				if page.NextPageToken == "" {
					break
				}
				req.PageToken = page.NextPageToken
			}
			require.Equal(t, want, got)
		})
	}
}

func TestProjectHistoryErrorsDoNotReturnPartialPages(t *testing.T) {
	for _, stage := range []string{"requests", "get", "list", "cancelled", "wrong request", "wrong project", "invalid log"} {
		t.Run(stage, func(t *testing.T) {
			f := newProjectHistoryFixture(t)
			var requestErr error
			if stage == "requests" {
				requestErr = assert.AnError
			}
			f.requests.EXPECT().List(gomock.Any(), storage.RequestAcceptanceRange{AcceptedBeforeMs: 1000, Limit: 51}).Return([]entity.RequestAcceptance{{RequestID: "2", AcceptedAtMs: 200}, {RequestID: "1", AcceptedAtMs: 100}}, requestErr)
			req := entity.ListProjectHistoryRequest{Queue: "queue", Project: "service"}
			if stage != "requests" {
				first := entity.ProjectLog{Project: "service", RequestID: "2", TimestampMs: 1, StateSource: entity.ProjectStateSourceFact}
				second := first
				second.RequestID = "1"
				var logErr error
				switch stage {
				case "get", "list":
					logErr = assert.AnError
				case "cancelled":
					logErr = context.Canceled
				case "wrong request":
					second.RequestID = "3"
				case "wrong project":
					second.Project = "other"
				case "invalid log":
					second.TimestampMs = 0
				}
				if stage == "list" {
					req.Project = ""
					f.logs.EXPECT().List(gomock.Any(), "2", storage.ProjectLogRange{Limit: 51}).Return([]entity.ProjectLog{first}, nil)
					f.logs.EXPECT().List(gomock.Any(), "1", storage.ProjectLogRange{Limit: 50}).Return(nil, logErr)
				} else {
					f.logs.EXPECT().Get(gomock.Any(), "service", "2").Return(first, nil)
					f.logs.EXPECT().Get(gomock.Any(), "service", "1").Return(second, logErr)
				}
			}
			got, err := f.c.ListProjectHistory(context.Background(), req)
			require.Error(t, err)
			require.Empty(t, got)
			if stage == "requests" || stage == "get" || stage == "list" {
				require.ErrorIs(t, err, assert.AnError)
			}
			if stage == "cancelled" {
				require.ErrorIs(t, err, context.Canceled)
			}
		})
	}
}

func TestProjectHistoryStorageAndContextErrors(t *testing.T) {
	factory := storagemock.NewMockFactory(gomock.NewController(t))
	factory.EXPECT().For(storage.Config{QueueName: "queue"}).Return(nil, assert.AnError)
	c := NewListProjectHistoryController(zap.NewNop().Sugar(), tally.NoopScope, factory, []string{"queue"})
	got, err := c.ListProjectHistory(context.Background(), entity.ListProjectHistoryRequest{Queue: "queue"})
	require.ErrorIs(t, err, assert.AnError)
	require.Empty(t, got)
	f := newProjectHistoryFixture(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	got, err = f.c.ListProjectHistory(ctx, entity.ListProjectHistoryRequest{Queue: "queue"})
	require.ErrorIs(t, err, context.Canceled)
	require.Empty(t, got)
}

func TestProjectHistoryRequestWindow(t *testing.T) {
	f := newProjectHistoryFixture(t)
	f.requests.EXPECT().List(gomock.Any(), storage.RequestAcceptanceRange{AcceptedAtOrAfterMs: 100, AcceptedBeforeMs: 400, Limit: 51}).Return([]entity.RequestAcceptance{{RequestID: "3", AcceptedAtMs: 300}, {RequestID: "1", AcceptedAtMs: 100}}, nil)
	f.logs.EXPECT().Get(gomock.Any(), "service", "3").Return(entity.ProjectLog{}, storage.ErrNotFound)
	log := entity.ProjectLog{Project: "service", RequestID: "1", TimestampMs: 9000, StateSource: entity.ProjectStateSourceRepositoryGreen}
	f.logs.EXPECT().Get(gomock.Any(), "service", "1").Return(log, nil)
	result, err := f.c.ListProjectHistory(context.Background(), entity.ListProjectHistoryRequest{Queue: "queue", Project: "service", HasAcceptedAtOrAfterMs: true, AcceptedAtOrAfterMs: 100, HasAcceptedBeforeMs: true, AcceptedBeforeMs: 400})
	require.NoError(t, err)
	require.Equal(t, []entity.ProjectLog{log}, result.Entries)
	require.EqualValues(t, 100, result.AcceptedAtOrAfterMs)
	require.EqualValues(t, 400, result.AcceptedBeforeMs)
	require.Empty(t, result.NextPageToken)
}

func TestProjectHistoryInvalidRequests(t *testing.T) {
	valid := projectHistoryPageToken{Version: 1, Queue: "queue", Project: "service", AcceptedBeforeMs: 1000, Before: storage.RequestAcceptanceCursor{AcceptedAtMs: 100, RequestID: "1"}}
	for _, change := range []func(*projectHistoryPageToken){
		func(p *projectHistoryPageToken) { p.Version = 2 },
		func(p *projectHistoryPageToken) { p.Queue = "other" },
		func(p *projectHistoryPageToken) { p.Project = "other" },
		func(p *projectHistoryPageToken) { p.Before.AcceptedAtMs = 0 },
		func(p *projectHistoryPageToken) { p.Before.AcceptedAtMs = 1000 },
		func(p *projectHistoryPageToken) { p.Before.RequestID = "" },
		func(p *projectHistoryPageToken) { p.Before.RequestID = strings.Repeat("r", 1021) },
		func(p *projectHistoryPageToken) { p.Version = 0 },
		func(p *projectHistoryPageToken) { p.AcceptedAtOrAfterMs = -1 },
		func(p *projectHistoryPageToken) { p.AcceptedAtOrAfterMs = 200 },
		func(p *projectHistoryPageToken) { p.AcceptedBeforeMs = 0 },
		func(p *projectHistoryPageToken) { p.AfterProject = "a" },
		func(p *projectHistoryPageToken) { p.Project = ""; p.AfterProject = strings.Repeat("p", 1021) },
	} {
		token := valid
		change(&token)
		data, err := json.Marshal(token)
		require.NoError(t, err)
		_, err = resolveProjectHistoryPageToken(entity.ListProjectHistoryRequest{Queue: "queue", Project: "service", PageToken: base64.RawURLEncoding.EncodeToString(data)}, 1000)
		require.ErrorIs(t, err, ErrInvalidRequest)
	}
	data, err := json.Marshal(valid)
	require.NoError(t, err)
	for i, req := range []entity.ListProjectHistoryRequest{
		{}, {Queue: "other"}, {Queue: strings.Repeat("q", 256)}, {Queue: "queue", Project: strings.Repeat("p", 1021)},
		{Queue: "queue", PageSize: -1}, {Queue: "queue", PageSize: 201},
		{Queue: "queue", PageToken: "bad!"}, {Queue: "queue", PageToken: base64.RawURLEncoding.EncodeToString([]byte("not json"))},
		{Queue: "queue", HasAcceptedAtOrAfterMs: true, AcceptedAtOrAfterMs: -1},
		{Queue: "queue", HasAcceptedBeforeMs: true},
		{Queue: "queue", HasAcceptedBeforeMs: true, AcceptedBeforeMs: 100, HasAcceptedAtOrAfterMs: true, AcceptedAtOrAfterMs: 100},
		{Queue: "queue", Project: "service", PageToken: base64.RawURLEncoding.EncodeToString(data), HasAcceptedBeforeMs: true, AcceptedBeforeMs: 999},
		{Queue: "queue", Project: "service", PageToken: base64.RawURLEncoding.EncodeToString(data), HasAcceptedAtOrAfterMs: true, AcceptedAtOrAfterMs: 1},
		{Queue: "queue", PageToken: base64.RawURLEncoding.EncodeToString(data)},
	} {
		t.Run(strconv.Itoa(i), func(t *testing.T) {
			factory := storagemock.NewMockFactory(gomock.NewController(t))
			c := NewListProjectHistoryController(zap.NewNop().Sugar(), tally.NoopScope, factory, []string{"queue"})
			result, err := c.ListProjectHistory(context.Background(), req)
			require.ErrorIs(t, err, ErrInvalidRequest)
			require.Empty(t, result)
		})
	}
	valid.Project = ""
	valid.AfterProject = strings.Repeat("p", 1021)
	data, err = json.Marshal(valid)
	require.NoError(t, err)
	_, err = resolveProjectHistoryPageToken(entity.ListProjectHistoryRequest{Queue: "queue", PageToken: base64.RawURLEncoding.EncodeToString(data)}, 1000)
	require.ErrorIs(t, err, ErrInvalidRequest)
}

func TestProjectHistoryContinuesPastLegacyRequestIDs(t *testing.T) {
	f := newProjectHistoryFixture(t)
	requests := make([]entity.RequestAcceptance, 201)
	for i := range requests {
		requests[i] = entity.RequestAcceptance{Queue: "queue", RequestID: fmt.Sprintf("legacy/%d", i), AcceptedAtMs: int64(900 - i)}
	}
	requests = append(requests, entity.RequestAcceptance{Queue: "queue", RequestID: "1", AcceptedAtMs: 100})
	f.requests.EXPECT().List(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, bounds storage.RequestAcceptanceRange) ([]entity.RequestAcceptance, error) {
		var rows []entity.RequestAcceptance
		for _, request := range requests {
			if bounds.Before.RequestID == "" || request.AcceptedAtMs < bounds.Before.AcceptedAtMs {
				rows = append(rows, request)
			}
		}
		return rows[:min(len(rows), bounds.Limit)], nil
	}).AnyTimes()
	log := entity.ProjectLog{Project: "service", RequestID: "1", TimestampMs: 2000, StateSource: entity.ProjectStateSourceFact}
	f.logs.EXPECT().Get(gomock.Any(), "service", "1").Return(log, nil)
	req := entity.ListProjectHistoryRequest{Queue: "queue", Project: "service"}
	first, err := f.c.ListProjectHistory(context.Background(), req)
	require.NoError(t, err)
	require.Empty(t, first.Entries)
	require.NotEmpty(t, first.NextPageToken)
	req.PageToken = first.NextPageToken
	last, err := f.c.ListProjectHistory(context.Background(), req)
	require.NoError(t, err)
	require.Equal(t, []entity.ProjectLog{log}, last.Entries)
	require.Empty(t, last.NextPageToken)
}
