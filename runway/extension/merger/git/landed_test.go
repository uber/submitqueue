// Copyright (c) 2027 Uber Technologies, Inc.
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

package git

import (
	"context"
	"os"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	mergestrategypb "github.com/uber/submitqueue/api/base/mergestrategy/protopb"
	runwaymq "github.com/uber/submitqueue/api/runway/messagequeue"
	"github.com/uber/submitqueue/runway/extension/merger"
)

const (
	rebase  = mergestrategypb.Strategy_REBASE
	squash  = mergestrategypb.Strategy_SQUASH_REBASE
	mergeNF = mergestrategypb.Strategy_MERGE
	promote = mergestrategypb.Strategy_PROMOTE
)

func TestHasLanded_FollowsMerge(t *testing.T) {
	oneCommit := func(t *testing.T, f gitFixture, s mergestrategypb.Strategy) *runwaymq.MergeRequest {
		sha := f.pushPRCommit(t, "feature/a", "hello.txt", "hello\nearth\n", "tweak hello")
		return req("b", stepOf(s, "s1", uri(sha)))
	}
	twoCommitsOnOneLine := func(t *testing.T, f gitFixture, s mergestrategypb.Strategy) *runwaymq.MergeRequest {
		sha := f.pushMultiCommitPR(t, "feature/a",
			commitSpec{path: "hello.txt", contents: "hello\nmars\n", message: "first version"},
			commitSpec{path: "hello.txt", contents: "hello\nearth\n", message: "review fix"})
		return req("b", stepOf(s, "s1", uri(sha)))
	}
	// The upper change edits the line that the lower one wrote.
	stackOnOneLine := func(t *testing.T, f gitFixture) (string, string) {
		lower := f.pushPRCommit(t, "feature/lower", "hello.txt", "hello\nmars\n", "lower")
		upper := f.pushPRCommitFrom(t, lower, "feature/upper", "hello.txt", "hello\nearth\n", "upper")
		return lower, upper
	}
	stackInOneStep := func(t *testing.T, f gitFixture, s mergestrategypb.Strategy) *runwaymq.MergeRequest {
		lower, upper := stackOnOneLine(t, f)
		return req("b", stepOf(s, "s1", uri(lower), uri(upper)))
	}
	stackInTwoSteps := func(t *testing.T, f gitFixture, s mergestrategypb.Strategy) *runwaymq.MergeRequest {
		lower, upper := stackOnOneLine(t, f)
		return req("b", stepOf(s, "s1", uri(lower)), stepOf(s, "s2", uri(upper)))
	}

	type buildRequest func(*testing.T, gitFixture, mergestrategypb.Strategy) *runwaymq.MergeRequest
	tests := []struct {
		name       string
		strategies []mergestrategypb.Strategy
		build      buildRequest
	}{
		{"one commit", []mergestrategypb.Strategy{rebase, squash, mergeNF, promote}, oneCommit},
		{"two commits on one line", []mergestrategypb.Strategy{rebase, squash, mergeNF, promote}, twoCommitsOnOneLine},
		{"stack in one step", []mergestrategypb.Strategy{rebase, squash, mergeNF}, stackInOneStep},
		{"stack in two steps", []mergestrategypb.Strategy{rebase, squash, mergeNF}, stackInTwoSteps},
	}
	for _, tt := range tests {
		for _, strategy := range tt.strategies {
			t.Run(tt.name+"/"+strategy.String(), func(t *testing.T) {
				f := setupGitFixture(t)
				request := tt.build(t, f, strategy)
				m := f.newMerger(t, rebase)

				landed, err := m.HasLanded(context.Background(), request)
				require.NoError(t, err)
				assert.False(t, landed, "nothing was merged yet")

				_, err = m.Merge(context.Background(), request)
				require.NoError(t, err)
				landed, err = m.HasLanded(context.Background(), request)
				require.NoError(t, err)
				assert.True(t, landed)

				f.landOnMain(t, f.pushPRCommit(t, "feature/other", "other.txt", "other\n", "other"))
				landed, err = m.HasLanded(context.Background(), request)
				require.NoError(t, err)
				assert.True(t, landed, "a later commit elsewhere must not matter")
			})
		}
	}
}

// The author replaced the lower change, and the upper one still carries its old
// commit. Reading such a stack as landed could report a lower change that the
// target does not have.
func TestHasLanded_StackBuiltOnAnOldCommitOfTheLowerChange(t *testing.T) {
	tests := []struct {
		name          string
		newLower      string
		inTwoSteps    bool
		onlyOldLanded bool
	}{
		{name: "reworded in one step", newLower: "hello\nmars\n"},
		{name: "reworded in two steps", newLower: "hello\nmars\n", inTwoSteps: true},
		{name: "reindented and only the old one landed", newLower: "hello\n  mars\n", onlyOldLanded: true},
	}
	for _, tt := range tests {
		for _, strategy := range []mergestrategypb.Strategy{rebase, squash} {
			t.Run(tt.name+"/"+strategy.String(), func(t *testing.T) {
				f := setupGitFixture(t)
				oldLower := f.pushPRCommit(t, "feature/lower", "hello.txt", "hello\nmars\n", "lower")
				upper := f.pushPRCommitFrom(t, oldLower, "feature/upper", "hello.txt", "hello\nearth\n", "upper")
				newLower := f.pushPRCommit(t, "feature/relower", "hello.txt", tt.newLower, "lower, again")
				request := req("b", stepOf(strategy, "s1", uri(newLower), uri(upper)))
				if tt.inTwoSteps {
					request = req("b", stepOf(strategy, "s1", uri(newLower)), stepOf(strategy, "s2", uri(upper)))
				}
				m := f.newMerger(t, rebase)
				if tt.onlyOldLanded {
					f.advanceMain(t, upper)
				} else {
					_, err := m.Merge(context.Background(), request)
					require.NoError(t, err)
				}

				landed, err := m.HasLanded(context.Background(), request)
				require.NoError(t, err)
				assert.False(t, landed)
			})
		}
	}
}

func TestHasLanded_LaterCommitChangesTheSameLines(t *testing.T) {
	for name, contents := range map[string]string{"edited": "hello\npluto\n", "reverted": "hello\nworld\n"} {
		for _, strategy := range []mergestrategypb.Strategy{rebase, squash, mergeNF} {
			t.Run(name+"/"+strategy.String(), func(t *testing.T) {
				f := setupGitFixture(t)
				sha := f.pushPRCommit(t, "feature/a", "hello.txt", "hello\nearth\n", "tweak hello")
				request := req("b", stepOf(strategy, "s1", uri(sha)))
				m := f.newMerger(t, rebase)
				_, err := m.Merge(context.Background(), request)
				require.NoError(t, err)
				f.landOnMain(t, f.pushPRCommit(t, "feature/later", "hello.txt", contents, "later"))

				landed, err := m.HasLanded(context.Background(), request)
				require.NoError(t, err)
				assert.Equal(t, strategy == mergeNF, landed, "only MERGE keeps the change's own commit reachable")
			})
		}
	}
}

func TestHasLanded_NotLanded(t *testing.T) {
	tests := []struct {
		name  string
		build func(*testing.T, gitFixture) *runwaymq.MergeRequest
	}{
		{"conflicts with the target", func(t *testing.T, f gitFixture) *runwaymq.MergeRequest {
			_, sha := f.setupConflict(t)
			return req("b", stepOf(rebase, "s1", uri(sha)))
		}},
		{"only the first step is on the target", func(t *testing.T, f gitFixture) *runwaymq.MergeRequest {
			first := f.pushPRCommit(t, "feature/a", "hello.txt", "hello\nearth\n", "first")
			second := f.pushPRCommit(t, "feature/b", "extra.txt", "extra\n", "second")
			f.landOnMain(t, first)
			return req("b", stepOf(rebase, "s1", uri(first)), stepOf(rebase, "s2", uri(second)))
		}},
		{"only the lower change of a stack is on the target", func(t *testing.T, f gitFixture) *runwaymq.MergeRequest {
			lower, upper := f.pushStack(t)
			f.landOnMain(t, lower)
			return req("b", stepOf(rebase, "s1", uri(lower), uri(upper)))
		}},
		{"unrelated history", func(t *testing.T, f gitFixture) *runwaymq.MergeRequest {
			head, _ := f.pushImportedHistory(t, 1, commitSpec{path: "imported.txt", contents: "x\n", message: "import"})
			return req("b", stepOf(rebase, "s1", uri(head)))
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := setupGitFixture(t)
			request := tt.build(t, f)
			landed, err := f.newMerger(t, rebase).HasLanded(context.Background(), request)
			require.NoError(t, err)
			assert.False(t, landed)
		})
	}
}

func TestHasLanded_NoAnswer(t *testing.T) {
	f := setupGitFixture(t)
	sha := f.pushPRCommit(t, "feature/a", "hello.txt", "hello\nearth\n", "tweak hello")
	unreachable := setupGitFixture(t)
	require.NoError(t, os.RemoveAll(unreachable.remoteDir))

	tests := []struct {
		name         string
		fixture      gitFixture
		request      *runwaymq.MergeRequest
		wantTerminal bool
	}{
		{"request without steps", f, req("b"), true},
		{"commit that the remote does not have", f, req("b", stepOf(rebase, "s1", uri(fakeSHA))), true},
		{"unreachable remote", unreachable, req("b", stepOf(rebase, "s1", uri(sha))), false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := tt.fixture.newMerger(t, rebase).HasLanded(context.Background(), tt.request)
			require.Error(t, err)
			assert.Equal(t, tt.wantTerminal, merger.IsTerminal(err))
		})
	}
}

func TestHasLanded_IgnoresNewPullRequestHead(t *testing.T) {
	f := setupGitFixture(t)
	sha := f.pushPRCommit(t, "feature/a", "hello.txt", "hello\nearth\n", "tweak hello")
	f.publishPRRef(t, 1, sha)
	m := f.newMergerWith(t, func(p *Params) { p.CheckStaleness = true })
	request := req("b", stepOf(rebase, "s1", uri(sha)))
	_, err := m.Merge(context.Background(), request)
	require.NoError(t, err)
	f.publishPRRef(t, 1, f.pushPRCommit(t, "feature/a2", "extra.txt", "extra\n", "pushed after landing"))

	landed, err := m.HasLanded(context.Background(), request)
	require.NoError(t, err)
	assert.True(t, landed)
}

func TestHasLanded_ChangesNothing(t *testing.T) {
	f := setupGitFixture(t)
	mainBefore, conflicting := f.setupConflict(t)
	checkoutBefore := mustGitOutput(t, f.checkoutDir, "rev-parse", "HEAD")

	_, err := f.newMerger(t, rebase).HasLanded(context.Background(), req("b", stepOf(rebase, "s1", uri(conflicting))))
	require.NoError(t, err)
	assert.Equal(t, mainBefore, f.remoteHEAD(t))
	assert.Equal(t, checkoutBefore, mustGitOutput(t, f.checkoutDir, "rev-parse", "HEAD"))
	assert.True(t, f.checkoutClean(t))
}
