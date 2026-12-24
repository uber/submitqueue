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

package git

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	mergestrategypb "github.com/uber/submitqueue/api/base/mergestrategy/protopb"
	runwaypb "github.com/uber/submitqueue/api/runway/messagequeue/protopb"
	"github.com/uber/submitqueue/platform/extension/gitworkspace"
	"github.com/uber/submitqueue/runway/extension/merger"
)

// commandLog records, in order, each git subcommand a workspace runs and each
// credential refresh, so a test can check which commands a refresh preceded.
type commandLog struct{ entries []string }

const refreshEntry = "<refresh>"

type loggingWorkspaces struct {
	inner gitworkspace.Factory
	log   *commandLog
}

func (l loggingWorkspaces) For(ctx context.Context, repo string) (gitworkspace.Workspace, error) {
	ws, err := l.inner.For(ctx, repo)
	if err != nil {
		return nil, err
	}
	return loggingWorkspace{Workspace: ws, log: l.log}, nil
}

type loggingWorkspace struct {
	gitworkspace.Workspace
	log *commandLog
}

func (l loggingWorkspace) Exec(commands []gitworkspace.Command) ([]gitworkspace.Output, error) {
	for _, c := range commands {
		l.log.entries = append(l.log.entries, c.Args[0])
	}
	return l.Workspace.Exec(commands)
}

type loggingAuth struct {
	log *commandLog
	err error
}

func (a loggingAuth) Refresh(context.Context) error {
	a.log.entries = append(a.log.entries, refreshEntry)
	return a.err
}

func isRemoteCommand(subcommand string) bool {
	return subcommand == "fetch" || subcommand == "push" || subcommand == "ls-remote"
}

func TestMerge_RefreshesTheCredentialBeforeEachRemoteCommand(t *testing.T) {
	f := setupGitFixture(t)
	sha := f.pushPRCommit(t, "feature/a", "hello.txt", "hello\nearth\n", "tweak hello")
	log := &commandLog{}
	m := f.newMergerWith(t, func(p *Params) {
		p.Workspaces = loggingWorkspaces{inner: p.Workspaces, log: log}
		p.Auth = loggingAuth{log: log}
		p.CheckStaleness = true
	})

	res, err := m.Merge(context.Background(), req("b", stepOf(mergestrategypb.Strategy_REBASE, "s1", uri(sha))))
	require.NoError(t, err)
	assert.Equal(t, runwaypb.Outcome_SUCCEEDED, res.GetOutcome())

	var remote, refreshes int
	for i, entry := range log.entries {
		switch {
		case entry == refreshEntry:
			refreshes++
			require.Less(t, i+1, len(log.entries), "a refresh is followed by the command it was for")
			assert.True(t, isRemoteCommand(log.entries[i+1]), "refreshed before local command %q", log.entries[i+1])
		case isRemoteCommand(entry):
			remote++
			require.Positive(t, i, "remote command %q ran first, with no refresh", entry)
			assert.Equal(t, refreshEntry, log.entries[i-1], "remote command %q ran without a refresh", entry)
		}
	}
	assert.Positive(t, remote, "a merge fetches and pushes")
	assert.Equal(t, remote, refreshes)
}

func TestMerge_CredentialFailureIsRetryable(t *testing.T) {
	// An unreachable token endpoint says nothing about the change: the request
	// must stay retryable rather than fail as a conflict or an invalid request.
	f := setupGitFixture(t)
	sha := f.pushPRCommit(t, "feature/a", "hello.txt", "hello\nearth\n", "tweak hello")
	before := f.remoteHEAD(t)
	log := &commandLog{}
	m := f.newMergerWith(t, func(p *Params) {
		p.Workspaces = loggingWorkspaces{inner: p.Workspaces, log: log}
		p.Auth = loggingAuth{log: log, err: errors.New("token endpoint unreachable")}
	})

	_, err := m.Merge(context.Background(), req("b", stepOf(mergestrategypb.Strategy_REBASE, "s1", uri(sha))))
	require.Error(t, err)
	assert.ErrorContains(t, err, "token endpoint unreachable")
	assert.False(t, merger.IsTerminal(err), "a credential failure must stay retryable")
	assert.Equal(t, before, f.remoteHEAD(t), "nothing landed")
	for _, entry := range log.entries {
		assert.False(t, isRemoteCommand(entry), "remote command %q ran despite the failed refresh", entry)
	}
}
