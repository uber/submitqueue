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
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	gatewaypb "github.com/uber/submitqueue/api/submitqueue/gateway/protopb"
	"github.com/uber/submitqueue/platform/extension/consumergate"
	gatefile "github.com/uber/submitqueue/platform/extension/consumergate/file"
	"github.com/uber/submitqueue/submitqueue/client"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestSandboxChangesArePinnedAndSessionScoped(t *testing.T) {
	t.Setenv("PATH", t.TempDir())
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

type readingLabGateway struct {
	gatewaypb.UnimplementedSubmitQueueGatewayServer
	summaryCode, historyCode codes.Code
	events                   []*gatewaypb.HistoryEvent
	calls                    chan string
}

func (s *readingLabGateway) GetRequestSummaryByID(_ context.Context, req *gatewaypb.GetRequestSummaryByIDRequest) (*gatewaypb.GetRequestSummaryByIDResponse, error) {
	s.calls <- "summary:" + req.GetQueue() + ":" + req.GetSqid()
	if s.summaryCode != codes.OK {
		return nil, status.Error(s.summaryCode, "summary response")
	}
	return &gatewaypb.GetRequestSummaryByIDResponse{Request: &gatewaypb.RequestSummary{Sqid: req.GetSqid(), Queue: req.GetQueue(), Status: "started"}}, nil
}

func (s *readingLabGateway) GetRequestHistoryByID(_ context.Context, req *gatewaypb.GetRequestHistoryByIDRequest) (*gatewaypb.GetRequestHistoryByIDResponse, error) {
	s.calls <- "history:" + req.GetQueue() + ":" + req.GetSqid()
	if s.historyCode != codes.OK {
		return nil, status.Error(s.historyCode, "history response")
	}
	return &gatewaypb.GetRequestHistoryByIDResponse{Events: s.events}, nil
}

func TestExactRequestReadsHistoryIndependentlyOfSummary(t *testing.T) {
	events := []*gatewaypb.HistoryEvent{{Status: "started"}, {Status: "landed"}}
	for _, tt := range []struct {
		name                 string
		summaryCode, history codes.Code
		events               []*gatewaypb.HistoryEvent
		state                string
		failed               codes.Code
	}{
		{"projection missing", codes.NotFound, codes.OK, events, "history_only", codes.OK},
		{"no evidence", codes.NotFound, codes.NotFound, nil, "not_found", codes.OK},
		{"empty history", codes.NotFound, codes.OK, nil, "not_found", codes.OK},
		{"complete", codes.OK, codes.OK, events, "ok", codes.OK},
		{"summary but expired history", codes.OK, codes.NotFound, nil, "ok", codes.OK},
		{"history unavailable", codes.NotFound, codes.Unavailable, nil, "", codes.Unavailable},
		{"summary unavailable", codes.Unavailable, codes.OK, events, "", codes.Unavailable},
	} {
		t.Run(tt.name, func(t *testing.T) {
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			require.NoError(t, err)
			server := grpc.NewServer()
			recorder := &readingLabGateway{summaryCode: tt.summaryCode, historyCode: tt.history, events: tt.events, calls: make(chan string, 5)}
			gatewaypb.RegisterSubmitQueueGatewayServer(server, recorder)
			go func() { _ = server.Serve(listener) }()
			t.Cleanup(server.Stop)
			gw, err := client.New(client.Options{Addr: listener.Addr().String()})
			require.NoError(t, err)
			t.Cleanup(func() { _ = gw.Close() })
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			result, err := executeGatewayOperation(ctx, gw, gatewayOperation{Action: "requests", Request: "demo-queue/7", Limit: 1})
			assert.Equal(t, tt.failed, status.Code(err))
			if tt.failed == codes.OK {
				assert.Equal(t, tt.state, result.State)
				assert.Equal(t, "demo-queue/7", result.Request)
				assert.Equal(t, tt.summaryCode == codes.OK, len(result.Summary) > 0)
				if len(tt.events) != 0 {
					require.Len(t, result.History, 1)
					assert.JSONEq(t, `{"status":"landed"}`, string(result.History[0]))
					assert.True(t, result.Truncated)
				} else {
					assert.Empty(t, result.History)
				}
			}
			expected := []string{"summary:demo-queue:demo-queue/7"}
			if tt.summaryCode != codes.Unavailable {
				expected = append(expected, "history:demo-queue:demo-queue/7")
			}
			require.Len(t, recorder.calls, len(expected))
			for _, call := range expected {
				assert.Equal(t, call, <-recorder.calls)
			}
		})
	}
}

func TestChangeCancellationReturnsBeforeTouchingSessionWithOpenInput(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	input, writer := io.Pipe()
	defer input.Close()
	defer writer.Close()
	dir := t.TempDir()
	initial := manifest{labView: labView{Capabilities: []string{scopedTraffic}}}
	result := make(chan error, 1)
	go func() {
		result <- runTrafficCommand(ctx, input, io.Discard, dir, commandOptions{name: "change"}, initial)
	}()
	_, err := io.WriteString(writer, `{"base":`)
	require.NoError(t, err)
	cancel()
	select {
	case err := <-result:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(5 * time.Second):
		t.Fatal("canceled change waited for input EOF")
	}
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	assert.Empty(t, entries)
}
