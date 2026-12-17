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

package main

import (
	"context"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	gatewaypb "github.com/uber/submitqueue/api/submitqueue/gateway/protopb"
	"github.com/uber/submitqueue/platform/extension/consumergate"
	gatefile "github.com/uber/submitqueue/platform/extension/consumergate/file"
	gitexectest "github.com/uber/submitqueue/platform/git/exectest"
	"github.com/uber/submitqueue/submitqueue/client"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestSandboxChangesArePinnedAndSessionScoped(t *testing.T) {
	if os.Getenv(gitexectest.GitEnv) != "" {
		g := gitexectest.Git(t)
		t.Setenv("PATH", filepath.Dir(g)+string(os.PathListSeparator)+os.Getenv("PATH"))
	}
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("Git is required for the lab")
	}
	ctx := context.Background()
	dir, seed := t.TempDir(), t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Dir(sandboxRepo(dir)), 0o700))
	g := func(dir string, args ...string) string {
		t.Helper()
		o, err := gitOutput(ctx, dir, args...)
		require.NoError(t, err)
		return strings.TrimSpace(string(o))
	}
	g(dir, "init", "--bare", "-b", "main", sandboxRepo(dir))
	g(seed, "init", "-b", "main")
	require.NoError(t, os.WriteFile(filepath.Join(seed, "shared.txt"), []byte("seed\n"), 0o644))
	g(seed, "add", "shared.txt")
	g(seed, "-c", "user.name=Lab Test", "-c", "user.email=lab@example.invalid", "commit", "-m", "seed")
	g(seed, "push", sandboxRepo(dir), "main")
	pin := g(sandboxRepo(dir), "rev-parse", "refs/heads/main")
	m := manifest{labView: labView{SandboxBase: pin}}
	first, err := createSandboxChange(ctx, dir, m, changeInput{Base: "sandbox", Files: []edit{{Path: "shared.txt", Contents: "first\n"}}}, nil)
	require.NoError(t, err)
	second, err := createSandboxChange(ctx, dir, m, changeInput{Base: first.ID, Files: []edit{{Path: "separate/file.txt", Contents: "second\n"}}}, nil)
	require.NoError(t, err)
	assert.Equal(t, pin, first.Parent)
	assert.Equal(t, first.Pin, second.Parent)
	assert.Equal(t, "second", g(sandboxRepo(dir), "show", second.Pin+":separate/file.txt"))
	assert.Equal(t, pin, g(sandboxRepo(dir), "rev-parse", "refs/heads/main"))
	loaded, err := loadPinnedChange(ctx, dir, first.ID)
	require.NoError(t, err)
	assert.Equal(t, first, loaded)
	_, err = loadPinnedChange(ctx, t.TempDir(), first.ID)
	require.Error(t, err)
	g(sandboxRepo(dir), "update-ref", first.Ref, second.Pin, first.Pin)
	_, err = loadPinnedChange(ctx, dir, first.ID)
	require.Error(t, err)
}

func TestUnsafeEditDataIsRejectedBeforeChangingTheSandbox(t *testing.T) {
	for _, tt := range []struct{ name, path string }{{"absolute", "/etc/file"}, {"parent", "../outside"}, {"dot-git", ".git/config"}, {"dot-git-case", ".GIT/config"}, {"empty-segment", "one//file"}, {"windows-like", `C:\outside`}} {
		t.Run(tt.name, func(t *testing.T) {
			err := validateEdits(changeInput{Base: "sandbox", Files: []edit{{Path: tt.path, Contents: "safe"}}})
			require.Error(t, err)
		})
	}
	dir, outside := t.TempDir(), t.TempDir()
	outsideFile := filepath.Join(outside, "untouched")
	require.NoError(t, os.WriteFile(outsideFile, []byte("before"), 0o644))
	require.NoError(t, os.Symlink(outside, filepath.Join(dir, "link")))
	require.Error(t, applyEdit(dir, edit{Path: "link/untouched", Contents: "after"}))
	b, err := os.ReadFile(outsideFile)
	require.NoError(t, err)
	assert.Equal(t, "before", string(b))
}

func TestScopedGateHoldAndParkedObservationAreIndependent(t *testing.T) {
	ctx := context.Background()
	store := gatefile.New(t.TempDir())
	scope := gateScope{Group: "runway-merge", Tenant: labQueue, Partition: labQueue}
	held, err := changeLabGate(ctx, store, scope, "close", "")
	require.NoError(t, err)
	assert.Equal(t, "closed", held.State)
	assert.Empty(t, held.Parcels)
	_, err = changeLabGate(ctx, store, scope, "close", "")
	require.Error(t, err)
	_, err = changeLabGate(ctx, store, scope, "open", "hold-111111111111111111111111")
	require.Error(t, err)
	_, err = changeLabGate(ctx, store, gateScope{Group: "runway-merge", Tenant: labQueue}, "open", held.HoldID)
	require.Error(t, err)
	key, err := labGateKey(scope)
	require.NoError(t, err)
	entry, err := store.Enter(ctx, key)
	require.NoError(t, err)
	assert.True(t, entry.Blocked())
	d := consumergate.DeliveryDescriptor{Topic: "merge", MessageID: "test/message", Payload: []byte("not returned")}
	require.NoError(t, entry.Park(ctx, d))
	opened, err := changeLabGate(ctx, store, scope, "open", held.HoldID)
	require.NoError(t, err)
	assert.Equal(t, "open", opened.State)
	require.Len(t, opened.Parcels, 1)
	assert.Equal(t, "test/message", opened.Parcels[0].MessageID)
	admitted, err := store.Enter(ctx, key)
	require.NoError(t, err)
	assert.False(t, admitted.Blocked())
	require.NoError(t, admitted.Unpark(ctx, d))
	observed, err := gateState(ctx, store, scope)
	require.NoError(t, err)
	assert.Empty(t, observed.Parcels)
}

type recordedLabGateway struct {
	gatewaypb.UnimplementedSubmitQueueGatewayServer
	calls chan *gatewaypb.LandRequest
	code  codes.Code
}

func (s *recordedLabGateway) Land(_ context.Context, req *gatewaypb.LandRequest) (*gatewaypb.LandResponse, error) {
	s.calls <- req
	if s.code != codes.OK {
		return nil, status.Error(s.code, "test response")
	}
	return &gatewaypb.LandResponse{Sqid: "demo-queue/7"}, nil
}

func TestGatewayLandUsesOrderedChangesOnceAndDoesNotRetryAmbiguousResults(t *testing.T) {
	first := sandboxChangeURI("refs/heads/lab/change-000000000000000000000000", strings.Repeat("a", 40))
	second := sandboxChangeURI("refs/heads/lab/change-111111111111111111111111", strings.Repeat("b", 40))
	for _, tt := range []struct {
		code  codes.Code
		state string
	}{{codes.OK, "submitted"}, {codes.Unavailable, "unknown"}, {codes.InvalidArgument, "denied"}} {
		t.Run(tt.state, func(t *testing.T) {
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			require.NoError(t, err)
			server := grpc.NewServer()
			recorder := &recordedLabGateway{calls: make(chan *gatewaypb.LandRequest, 5), code: tt.code}
			gatewaypb.RegisterSubmitQueueGatewayServer(server, recorder)
			go func() { _ = server.Serve(listener) }()
			defer server.Stop()
			gw, err := client.New(client.Options{Addr: listener.Addr().String()})
			require.NoError(t, err)
			defer gw.Close()
			result, err := executeGatewayOperation(context.Background(), gw, gatewayOperation{Action: "land", URIs: []string{second, first}})
			require.NoError(t, err)
			assert.Equal(t, tt.state, result.State)
			require.Len(t, recorder.calls, 1)
			request := <-recorder.calls
			assert.Equal(t, labQueue, request.GetQueue())
			assert.Equal(t, []string{second, first}, request.GetChange().GetUris())
			if tt.code == codes.OK {
				assert.Equal(t, "demo-queue/7", result.Request)
			} else {
				assert.Empty(t, result.Request)
			}
		})
	}
}
