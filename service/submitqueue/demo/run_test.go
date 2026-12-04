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

package demo

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	mergestrategypb "github.com/uber/submitqueue/api/base/mergestrategy/protopb"
	pb "github.com/uber/submitqueue/api/submitqueue/gateway/protopb"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func fixtureOptions() Options {
	return Options{
		Count: 3, Files: 1, Folders: 2, Concurrency: 1, Prefix: "demo",
		RunID: "run", Queue: "q", Land: true, Strategy: mergestrategypb.Strategy_SQUASH_REBASE,
	}
}

func fixtureChange(spec ChangeSpec) Change {
	return Change{
		Branch: spec.Branch, HeadSHA: strings.Repeat("a", 40),
		URI: "change:" + spec.Branch, Label: spec.Branch,
	}
}

func TestWorkloadSubmissionModes(t *testing.T) {
	tests := []struct {
		name          string
		burst         bool
		stacked       bool
		wantLandSizes []int
		wantCreated   []int
	}{
		{name: "immediate", wantLandSizes: []int{1, 1, 1}, wantCreated: []int{1, 2, 3}},
		{name: "burst", burst: true, wantLandSizes: []int{1, 1, 1}, wantCreated: []int{3, 3, 3}},
		{name: "stack", stacked: true, wantLandSizes: []int{3}, wantCreated: []int{3}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			opts := fixtureOptions()
			opts.Burst, opts.Stacked = tt.burst, tt.stacked
			var specs []ChangeSpec
			var prepared []string
			var landSizes, createdAtLand []int
			src := NewMockSource(gomock.NewController(t))
			src.EXPECT().Open(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, spec ChangeSpec) (Change, error) {
				specs = append(specs, spec)
				return fixtureChange(spec), nil
			}).AnyTimes()
			gateway := NewMockGateway(gomock.NewController(t))
			gateway.EXPECT().History(gomock.Any(), gomock.Any(), gomock.Any()).Return(nil, nil).AnyTimes()
			gateway.EXPECT().Land(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, _ string, uris []string, _ mergestrategypb.Strategy) (string, error) {
				landSizes = append(landSizes, len(uris))
				createdAtLand = append(createdAtLand, len(specs))
				return fmt.Sprintf("id-%d", len(landSizes)), nil
			}).AnyTimes()
			readiness := NewMockReadiness(gomock.NewController(t))
			readiness.EXPECT().Wait(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, change Change) error {
				prepared = append(prepared, change.URI)
				return nil
			}).AnyTimes()

			result, err := Run(context.Background(), opts, Dependencies{
				Source: src, Gateway: gateway, Readiness: readiness,
			})
			require.NoError(t, err)
			assert.Equal(t, tt.wantLandSizes, landSizes)
			assert.Equal(t, tt.wantCreated, createdAtLand)
			require.Len(t, result.Changes, 3)
			assert.Len(t, prepared, 3)
			assert.Len(t, result.Requests, len(tt.wantLandSizes))
			for i, spec := range specs {
				assert.Equal(t, tt.stacked && i > 0, spec.HasParent)
				if spec.HasParent {
					assert.Equal(t, result.Changes[i-1], spec.Parent)
				}
			}
		})
	}
}

func TestBurstWaitsForAllReadiness(t *testing.T) {
	opts := fixtureOptions()
	opts.Burst = true
	var prepared, calls int
	expected := errors.New("readiness failed")
	gateway := NewMockGateway(gomock.NewController(t))
	gateway.EXPECT().History(gomock.Any(), gomock.Any(), gomock.Any()).Return(nil, nil).AnyTimes()
	gateway.EXPECT().Land(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(func(context.Context, string, []string, mergestrategypb.Strategy) (string, error) {
		calls++
		return "id", nil
	}).AnyTimes()
	readiness := NewMockReadiness(gomock.NewController(t))
	readiness.EXPECT().Wait(gomock.Any(), gomock.Any()).DoAndReturn(func(context.Context, Change) error {
		prepared++
		if prepared == 3 {
			return expected
		}
		return nil
	}).AnyTimes()

	source := NewMockSource(gomock.NewController(t))
	source.EXPECT().Open(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, spec ChangeSpec) (Change, error) { return fixtureChange(spec), nil }).AnyTimes()

	result, err := Run(context.Background(), opts, Dependencies{
		Source:  source,
		Gateway: gateway, Readiness: readiness,
	})
	require.ErrorIs(t, err, expected)
	assert.Len(t, result.Changes, 3)
	assert.Empty(t, result.Requests)
	assert.Zero(t, calls)
}

func TestIndependentCreationIsBoundedAndOverlapsSubmission(t *testing.T) {
	opts := fixtureOptions()
	opts.Concurrency = 2
	opts.Count = 4
	entered := make(chan struct{}, 4)
	release := make(chan struct{})
	landed := make(chan struct{}, 4)
	done := make(chan error, 1)
	src := NewMockSource(gomock.NewController(t))
	src.EXPECT().Open(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, spec ChangeSpec) (Change, error) {
		entered <- struct{}{}
		if strings.HasSuffix(spec.Branch, "/1") {
			return fixtureChange(spec), nil
		}
		select {
		case <-release:
			return fixtureChange(spec), nil
		case <-ctx.Done():
			return Change{}, ctx.Err()
		}
	}).AnyTimes()
	gateway := NewMockGateway(gomock.NewController(t))
	gateway.EXPECT().History(gomock.Any(), gomock.Any(), gomock.Any()).Return(nil, nil).AnyTimes()
	gateway.EXPECT().Land(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, _ string, uris []string, _ mergestrategypb.Strategy) (string, error) {
		landed <- struct{}{}
		return uris[0], nil
	}).AnyTimes()
	go func() {
		_, err := Run(context.Background(), opts, Dependencies{Source: src, Gateway: gateway})
		done <- err
	}()
	<-landed
	<-entered
	<-entered
	<-entered
	select {
	case <-entered:
		assert.Fail(t, "creation exceeded the two active workers")
	default:
	}
	close(release)
	require.NoError(t, <-done)
}

func TestPartialFailurePreservesAcceptedArtifacts(t *testing.T) {
	opts := fixtureOptions()
	expected := errors.New("creation failed")
	calls := 0
	gateway := NewMockGateway(gomock.NewController(t))
	gateway.EXPECT().Land(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, _ string, uris []string, _ mergestrategypb.Strategy) (string, error) {
		return strings.Join(uris, ","), nil
	}).AnyTimes()
	gateway.EXPECT().History(gomock.Any(), gomock.Any(), gomock.Any()).Return(nil, nil).AnyTimes()

	source := NewMockSource(gomock.NewController(t))
	source.EXPECT().Open(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, spec ChangeSpec) (Change, error) {
		calls++
		if calls == 2 {
			return Change{Branch: spec.Branch}, expected
		}
		return fixtureChange(spec), nil
	}).AnyTimes()

	result, err := Run(context.Background(), opts, Dependencies{
		Gateway: gateway,
		Source:  source,
	})
	require.ErrorIs(t, err, expected)
	assert.Equal(t, 2, calls)
	assert.Len(t, result.Changes, 2)
	require.Len(t, result.Requests, 1)
	assert.Equal(t, "accepted", result.Requests[0].Status)
	assert.Equal(t, "change:demo/run/1", result.Requests[0].ID)
}

func TestExistingChangesAreNotCreatedOrMutated(t *testing.T) {
	opts := fixtureOptions()
	opts.Stacked = true
	changes := []Change{fixtureChange(ChangeSpec{Branch: "first"}), fixtureChange(ChangeSpec{Branch: "second"})}
	want := append([]Change(nil), changes...)
	var uris []string
	gateway := NewMockGateway(gomock.NewController(t))
	gateway.EXPECT().History(gomock.Any(), gomock.Any(), gomock.Any()).Return(nil, nil).AnyTimes()
	gateway.EXPECT().Land(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, _ string, in []string, _ mergestrategypb.Strategy) (string, error) {
		uris = append([]string(nil), in...)
		return "opaque/id", nil
	}).AnyTimes()
	source := NewMockSource(gomock.NewController(t))
	source.EXPECT().Open(gomock.Any(), gomock.Any()).DoAndReturn(func(context.Context, ChangeSpec) (Change, error) {
		return Change{}, errors.New("existing changes must not invoke Source")
	}).AnyTimes()

	result, err := RunExisting(context.Background(), opts, changes, Dependencies{
		Gateway: gateway, Source: source,
	})
	require.NoError(t, err)
	assert.Equal(t, want, changes)
	assert.Equal(t, []string{changes[0].URI, changes[1].URI}, uris)
	require.Len(t, result.Requests, 1)
	result.Changes[0].URI = "mutated"
	assert.Equal(t, want, changes)
	assert.Equal(t, want, result.Requests[0].Changes)
}

func TestCreateOnlySkipsGatewayAndReadiness(t *testing.T) {
	opts := fixtureOptions()
	opts.Land, opts.Watch = false, true
	readiness := NewMockReadiness(gomock.NewController(t))
	readiness.EXPECT().Wait(gomock.Any(), gomock.Any()).DoAndReturn(func(context.Context, Change) error {
		return errors.New("create-only must not wait")
	}).AnyTimes()

	source := NewMockSource(gomock.NewController(t))
	source.EXPECT().Open(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, spec ChangeSpec) (Change, error) { return fixtureChange(spec), nil }).AnyTimes()

	result, err := Run(context.Background(), opts, Dependencies{
		Source:    source,
		Readiness: readiness,
	})
	require.NoError(t, err)
	assert.Len(t, result.Changes, 3)
	assert.Empty(t, result.Requests)
}

func TestWatchReturnsHistoryAndTerminalVerdict(t *testing.T) {
	for _, terminal := range []string{"landed", "error", "cancelled"} {
		t.Run(terminal, func(t *testing.T) {
			opts := fixtureOptions()
			opts.Count, opts.Watch = 1, true
			gateway := NewMockGateway(gomock.NewController(t))
			gateway.EXPECT().Land(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, _ string, uris []string, _ mergestrategypb.Strategy) (string, error) {
				return strings.Join(uris, ","), nil
			}).AnyTimes()
			events := []*pb.HistoryEvent{{Status: "accepted"}, {Status: terminal, Metadata: map[string]string{"build_url": "build"}}}
			gateway.EXPECT().History(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(func(context.Context, string, string) ([]*pb.HistoryEvent, error) { return events, nil }).AnyTimes()
			source := NewMockSource(gomock.NewController(t))
			source.EXPECT().Open(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, spec ChangeSpec) (Change, error) { return fixtureChange(spec), nil }).AnyTimes()

			result, err := Run(context.Background(), opts, Dependencies{
				Source:  source,
				Gateway: gateway,
			})
			if terminal == "landed" {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
			}
			require.Len(t, result.Requests, 1)
			assert.Equal(t, terminal, result.Requests[0].Status)
			assert.Equal(t, events, result.Requests[0].History)
			result.Requests[0].History[1].Metadata["build_url"] = "changed"
			assert.Equal(t, "build", events[1].Metadata["build_url"])
		})
	}
}

func TestWatchFailureDoesNotCancelCreationOrSubmission(t *testing.T) {
	opts := fixtureOptions()
	opts.Count, opts.Concurrency, opts.Watch = 2, 2, true
	historyFailed := make(chan struct{})
	var once sync.Once
	gateway := NewMockGateway(gomock.NewController(t))
	gateway.EXPECT().Land(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, _ string, uris []string, _ mergestrategypb.Strategy) (string, error) {
		return strings.Join(uris, ","), nil
	}).AnyTimes()
	gateway.EXPECT().History(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(func(context.Context, string, string) ([]*pb.HistoryEvent, error) {
		once.Do(func() { close(historyFailed) })
		return nil, status.Error(codes.PermissionDenied, "denied")
	}).AnyTimes()
	source := NewMockSource(gomock.NewController(t))
	source.EXPECT().Open(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, spec ChangeSpec) (Change, error) {
		if !strings.HasSuffix(spec.Branch, "/1") {
			<-historyFailed
		}
		if err := ctx.Err(); err != nil {
			return Change{}, err
		}
		return fixtureChange(spec), nil
	}).AnyTimes()

	result, err := Run(context.Background(), opts, Dependencies{
		Source:  source,
		Gateway: gateway,
	})
	require.Error(t, err)
	var grpcErr interface{ GRPCStatus() *status.Status }
	require.ErrorAs(t, err, &grpcErr)
	assert.Equal(t, codes.PermissionDenied, grpcErr.GRPCStatus().Code())
	require.Len(t, result.Changes, 2)
	require.Len(t, result.Requests, 2)
	for _, request := range result.Requests {
		assert.Equal(t, "accepted", request.Status)
	}
}

func TestSiblingFailureDoesNotCancelInFlightLand(t *testing.T) {
	opts := fixtureOptions()
	opts.Count, opts.Concurrency = 3, 3
	landStarted := make(chan struct{})
	thirdWaiting := make(chan struct{})
	siblingsCancelled := make(chan struct{})
	var landErr error
	gateway := NewMockGateway(gomock.NewController(t))
	gateway.EXPECT().History(gomock.Any(), gomock.Any(), gomock.Any()).Return(nil, nil).AnyTimes()
	gateway.EXPECT().Land(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, _ string, uris []string, _ mergestrategypb.Strategy) (string, error) {
		close(landStarted)
		<-siblingsCancelled
		landErr = ctx.Err()
		return strings.Join(uris, ","), nil
	}).AnyTimes()
	readiness := NewMockReadiness(gomock.NewController(t))
	readiness.EXPECT().Wait(gomock.Any(), gomock.Any()).DoAndReturn(func(gate context.Context, change Change) error {
		switch {
		case strings.HasSuffix(change.Branch, "/1"):
			// Change 3 must be inside Wait before the gate cancels, or it is skipped and nothing releases Land.
			<-landStarted
			<-thirdWaiting
			return fmt.Errorf("not ready")
		case strings.HasSuffix(change.Branch, "/3"):
			close(thirdWaiting)
			<-gate.Done()
			close(siblingsCancelled)
			return gate.Err()
		}
		return nil
	}).AnyTimes()

	source := NewMockSource(gomock.NewController(t))
	source.EXPECT().Open(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, spec ChangeSpec) (Change, error) { return fixtureChange(spec), nil }).AnyTimes()

	result, err := Run(context.Background(), opts, Dependencies{
		Source:    source,
		Gateway:   gateway,
		Readiness: readiness,
	})
	require.Error(t, err)
	assert.NoError(t, landErr)
	require.Len(t, result.Requests, 1)
	assert.Equal(t, "change:demo/run/2", result.Requests[0].ID)
}

func TestInvalidWorkloadsFailBeforeCreation(t *testing.T) {
	for _, mutate := range []func(*Options){
		func(o *Options) { o.Count = 0 },
		func(o *Options) { o.Concurrency = 0 },
		func(o *Options) { o.Files = 0 },
		func(o *Options) { o.Folders = -1 },
		func(o *Options) { o.Queue = "" },
		func(o *Options) { o.RunID = "../escape" },
		func(o *Options) { o.Prefix = "../escape" },
	} {
		opts := fixtureOptions()
		mutate(&opts)
		_, err := Run(context.Background(), opts, Dependencies{})
		require.Error(t, err)
	}
}

func TestCallerCancellationDuringWatch(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	opts := fixtureOptions()
	opts.Count, opts.Watch = 1, true
	gateway := NewMockGateway(gomock.NewController(t))
	gateway.EXPECT().Land(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, _ string, uris []string, _ mergestrategypb.Strategy) (string, error) {
		return strings.Join(uris, ","), nil
	}).AnyTimes()
	gateway.EXPECT().History(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(func(context.Context, string, string) ([]*pb.HistoryEvent, error) {
		cancel()
		return nil, context.Canceled
	}).AnyTimes()
	source := NewMockSource(gomock.NewController(t))
	source.EXPECT().Open(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, spec ChangeSpec) (Change, error) { return fixtureChange(spec), nil }).AnyTimes()

	result, err := Run(ctx, opts, Dependencies{
		Source:  source,
		Gateway: gateway,
	})
	require.ErrorIs(t, err, context.Canceled)
	require.Len(t, result.Requests, 1)
	assert.Equal(t, "accepted", result.Requests[0].Status)
}

func TestWatchRetainsKnownHistoryAfterEmptyRead(t *testing.T) {
	opts := fixtureOptions()
	opts.Count, opts.Watch = 1, true
	gateway := NewMockGateway(gomock.NewController(t))
	gateway.EXPECT().Land(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, _ string, uris []string, _ mergestrategypb.Strategy) (string, error) {
		return strings.Join(uris, ","), nil
	}).AnyTimes()
	calls := 0
	known := []*pb.HistoryEvent{{Status: "started", Metadata: map[string]string{"build_url": "build"}}}
	gateway.EXPECT().History(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(func(context.Context, string, string) ([]*pb.HistoryEvent, error) {
		calls++
		switch calls {
		case 1:
			return known, nil
		case 2:
			return nil, nil
		default:
			return nil, status.Error(codes.PermissionDenied, "denied")
		}
	}).AnyTimes()
	source := NewMockSource(gomock.NewController(t))
	source.EXPECT().Open(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, spec ChangeSpec) (Change, error) { return fixtureChange(spec), nil }).AnyTimes()

	result, err := Run(context.Background(), opts, Dependencies{
		Source:  source,
		Gateway: gateway,
	})
	require.Error(t, err)
	require.Len(t, result.Requests, 1)
	assert.Equal(t, "started", result.Requests[0].Status)
	assert.Equal(t, known, result.Requests[0].History)
}
