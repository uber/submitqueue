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

package request

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/uber-go/tally"
	"github.com/uber/submitqueue/platform/base/change"
	"github.com/uber/submitqueue/platform/base/change/reviewuri"
	"github.com/uber/submitqueue/submitqueue/entity"
	"github.com/uber/submitqueue/submitqueue/extension/storage"
	storagemock "github.com/uber/submitqueue/submitqueue/extension/storage/mock"
	"go.uber.org/mock/gomock"
)

func TestEnsureReviewRequestMappings(t *testing.T) {
	shaA, shaB := strings.Repeat("a", 40), strings.Repeat("b", 40)
	logical := "github://github.example.com/team/repo/pull/1"
	summary := entity.RequestSummary{Queue: "q", RequestID: "7", ReceivedAtMs: 100, ChangeURIs: []string{logical + "/" + shaA, logical + "/" + shaA + "?test=true", logical + "/" + shaB, "custom://provider/1"}}
	for _, duplicate := range []bool{false, true} {
		t.Run(map[bool]string{false: "new", true: "redelivery"}[duplicate], func(t *testing.T) {
			store := storagemock.NewMockReviewRequestStore(gomock.NewController(t))
			var err error
			if duplicate {
				err = storage.ErrAlreadyExists
			}
			for _, version := range []string{"", logical + "/" + shaA, logical + "/" + shaA + "?test=true", logical + "/" + shaB} {
				store.EXPECT().Create(gomock.Any(), entity.ReviewRequest{Queue: "q", RequestID: "7", ReceivedAtMs: 100, ReviewURI: change.ReviewURI(logical), ChangeURI: version}).Return(err)
			}
			require.NoError(t, ensureReviewRequestMappings(context.Background(), store, reviewuri.Builtins(), summary, tally.NoopScope))
		})
	}
	t.Run("partial failure is retried with the same immutable keys", func(t *testing.T) {
		store := storagemock.NewMockReviewRequestStore(gomock.NewController(t))
		scope := tally.NewTestScope("", nil)
		writeErr := errors.New("write failed")
		first := entity.ReviewRequest{Queue: "q", RequestID: "7", ReceivedAtMs: 100, ReviewURI: change.ReviewURI(logical)}
		pin := first
		pin.ChangeURI = logical + "/" + shaA
		gomock.InOrder(store.EXPECT().Create(gomock.Any(), first).Return(storage.ErrAlreadyExists), store.EXPECT().Create(gomock.Any(), pin).Return(writeErr))
		require.ErrorIs(t, ensureReviewRequestMappings(context.Background(), store, reviewuri.Builtins(), summary, scope), writeErr)
		require.Empty(t, scope.Snapshot().Counters(), "storage failure must not be counted as an identity skip")
	})
}

func TestReviewMappingSkipsOptionalInvalidIdentities(t *testing.T) {
	store := storagemock.NewMockReviewRequestStore(gomock.NewController(t))
	scope := tally.NewTestScope("", nil)
	reviewURI := change.ReviewURI("github://github.example.com/team/repo/pull/7")
	changeURI := string(reviewURI) + "/" + strings.Repeat("a", 40)
	for _, exactURI := range []string{"", changeURI} {
		store.EXPECT().Create(gomock.Any(), entity.ReviewRequest{Queue: "q", RequestID: "7", ReceivedAtMs: 100, ReviewURI: reviewURI, ChangeURI: exactURI}).Return(nil)
	}
	summary := entity.RequestSummary{Queue: "q", RequestID: "7", ReceivedAtMs: 100, ChangeURIs: []string{
		"unknown://provider/R7/v2", "custom://another/R8/v3",
		"phab://review.example.com/D1/not-a-diff", "not a URI", changeURI,
	}}
	require.NoError(t, ensureReviewRequestMappings(context.Background(), store, reviewuri.Builtins(), summary, scope))
	counters := scope.Snapshot().Counters()
	require.Len(t, counters, 2)
	for _, reason := range []string{"unsupported_provider", "invalid_identity"} {
		counter, ok := counters["review_request_mapping.skipped+reason="+reason]
		require.True(t, ok)
		require.Equal(t, int64(2), counter.Value())
		require.Equal(t, map[string]string{"reason": reason}, counter.Tags())
	}
}

func TestGitReviewMappingsDoNotGroupCommitsOnSameRef(t *testing.T) {
	store := storagemock.NewMockReviewRequestStore(gomock.NewController(t))
	prefix := "git://git.example.com/team/repo/refs%2Fheads%2Fmain/"
	summary := entity.RequestSummary{Queue: "q", RequestID: "7", ReceivedAtMs: 100, ChangeURIs: []string{prefix + strings.Repeat("a", 40), prefix + strings.Repeat("b", 40)}}
	for _, uri := range summary.ChangeURIs {
		for _, exact := range []string{"", uri} {
			store.EXPECT().Create(gomock.Any(), entity.ReviewRequest{Queue: "q", RequestID: "7", ReceivedAtMs: 100, ReviewURI: change.ReviewURI(uri), ChangeURI: exact}).Return(nil)
		}
	}
	require.NoError(t, ensureReviewRequestMappings(context.Background(), store, reviewuri.Builtins(), summary, tally.NoopScope))
}
