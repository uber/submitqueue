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

package tangoclient

//go:generate mockgen -destination=tango_mock_test.go -package=tangoclient github.com/uber/tango/tangopb TangoYARPCClient,TangoServiceGetChangedTargetsYARPCClient

import (
	"context"
	"errors"
	"io"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/uber-go/tally"
	"github.com/uber/tango/tangopb"
	"go.uber.org/mock/gomock"
	"go.uber.org/yarpc"

	"github.com/uber/submitqueue/platform/base/change"
	changesetmock "github.com/uber/submitqueue/submitqueue/core/changeset/mock"
	"github.com/uber/submitqueue/submitqueue/entity"
	baserevisionmock "github.com/uber/submitqueue/submitqueue/extension/baserevision/mock"
	"github.com/uber/submitqueue/submitqueue/extension/conflict/tango"
)

const testBaseRevision = "9f2c1d0e3a4b5c6d7e8f9a0b1c2d3e4f5a6b7c8d"

var errTestFailure = errors.New("dependency down")

type streamFixture struct {
	responses []*tangopb.GetChangedTargetsResponse
	endErr    error
}

func changedTargets(targets ...*tangopb.ChangedTarget) *tangopb.GetChangedTargetsResponse {
	return &tangopb.GetChangedTargetsResponse{Item: &tangopb.GetChangedTargetsResponse_ChangedTargets{
		ChangedTargets: &tangopb.ChangedTargets{ChangedTargets: targets},
	}}
}

func metadata(labels map[int32]string) *tangopb.GetChangedTargetsResponse {
	return &tangopb.GetChangedTargetsResponse{Item: &tangopb.GetChangedTargetsResponse_Metadata{
		Metadata: &tangopb.Metadata{TargetIdMapping: labels},
	}}
}

func target(changeType tangopb.ChangeType, oldID, newID, distance int32) *tangopb.ChangedTarget {
	changed := &tangopb.ChangedTarget{ChangeType: changeType, Distance: distance}
	if oldID != 0 {
		changed.OldTarget = &tangopb.OptimizedTarget{Id: oldID}
	}
	if newID != 0 {
		changed.NewTarget = &tangopb.OptimizedTarget{Id: newID}
	}
	return changed
}

func targetWithDependencies(changeType tangopb.ChangeType, oldID, newID, distance int32, oldDeps, newDeps []int32) *tangopb.ChangedTarget {
	changed := target(changeType, oldID, newID, distance)
	if changed.OldTarget != nil {
		changed.OldTarget.DirectDependencies = oldDeps
	}
	if changed.NewTarget != nil {
		changed.NewTarget.DirectDependencies = newDeps
	}
	return changed
}

func TestClient_ChangedTargets(t *testing.T) {
	edgeChange := targetWithDependencies(tangopb.CHANGE_TYPE_CHANGED, 1, 1, 1, []int32{3}, []int32{4, 3, 4})
	tests := []struct {
		name                        string
		stream                      *streamFixture
		openErr                     error
		includeNewDependencyTargets bool
		want                        []tango.LabelDistance
		wantError                   bool
	}{
		{
			name: "labels target chunks with repeated mappings and empty trailing metadata",
			stream: &streamFixture{responses: []*tangopb.GetChangedTargetsResponse{
				changedTargets(target(tangopb.CHANGE_TYPE_CHANGED, 1, 1, 0), target(tangopb.CHANGE_TYPE_NEW, 0, 2, 0)),
				changedTargets(target(tangopb.CHANGE_TYPE_CHANGED, 3, 3, 2)),
				metadata(map[int32]string{1: "//app:lib", 2: "//app:new", 3: "//app:bin"}),
				metadata(map[int32]string{1: "//app:lib"}),
				metadata(nil),
			}},
			want: []tango.LabelDistance{
				{Label: "//app:lib", Distance: 0},
				{Label: "//app:new", Distance: 0},
				{Label: "//app:bin", Distance: 2},
			},
		},
		{
			name: "labels targets across metadata messages",
			stream: &streamFixture{responses: []*tangopb.GetChangedTargetsResponse{
				changedTargets(target(tangopb.CHANGE_TYPE_CHANGED, 1, 1, 0), target(tangopb.CHANGE_TYPE_CHANGED, 3, 3, 2)),
				metadata(map[int32]string{1: "//app:lib"}),
				metadata(map[int32]string{3: "//app:bin"}),
			}},
			want: []tango.LabelDistance{
				{Label: "//app:lib", Distance: 0},
				{Label: "//app:bin", Distance: 2},
			},
		},
		{
			name: "deleted target is labeled by its old ID",
			stream: &streamFixture{responses: []*tangopb.GetChangedTargetsResponse{
				changedTargets(target(tangopb.CHANGE_TYPE_DELETED, 7, 0, 0)),
				metadata(map[int32]string{7: "//app:gone"}),
			}},
			want: []tango.LabelDistance{{Label: "//app:gone", Distance: 0}},
		},
		{
			name:      "empty stream fails",
			stream:    &streamFixture{},
			wantError: true,
		},
		{
			name: "metadata alone is an empty result",
			stream: &streamFixture{responses: []*tangopb.GetChangedTargetsResponse{
				metadata(map[int32]string{}),
			}},
			want: []tango.LabelDistance{},
		},
		{
			name:      "failure to open the stream fails",
			openErr:   errTestFailure,
			wantError: true,
		},
		{
			name: "stream error fails",
			stream: &streamFixture{
				responses: []*tangopb.GetChangedTargetsResponse{changedTargets(target(tangopb.CHANGE_TYPE_NEW, 0, 1, 0))},
				endErr:    errTestFailure,
			},
			wantError: true,
		},
		{
			name: "targets without metadata fail",
			stream: &streamFixture{responses: []*tangopb.GetChangedTargetsResponse{
				changedTargets(target(tangopb.CHANGE_TYPE_NEW, 0, 1, 0)),
			}},
			wantError: true,
		},
		{
			name: "target missing from the mapping fails",
			stream: &streamFixture{responses: []*tangopb.GetChangedTargetsResponse{
				changedTargets(target(tangopb.CHANGE_TYPE_NEW, 0, 1, 0)),
				metadata(map[int32]string{2: "//app:other"}),
			}},
			wantError: true,
		},
		{
			name: "empty label fails without returning partial results",
			stream: &streamFixture{responses: []*tangopb.GetChangedTargetsResponse{
				changedTargets(target(tangopb.CHANGE_TYPE_NEW, 0, 1, 0), target(tangopb.CHANGE_TYPE_NEW, 0, 2, 0)),
				metadata(map[int32]string{1: "//app:lib", 2: ""}),
			}},
			wantError: true,
		},
		{
			name: "invalid change type fails even with a target and label",
			stream: &streamFixture{responses: []*tangopb.GetChangedTargetsResponse{
				changedTargets(target(tangopb.CHANGE_TYPE_INVALID, 0, 1, 0)),
				metadata(map[int32]string{1: "//app:lib"}),
			}},
			wantError: true,
		},
		{
			name: "unknown change type fails even with a target and label",
			stream: &streamFixture{responses: []*tangopb.GetChangedTargetsResponse{
				changedTargets(target(tangopb.ChangeType(100), 0, 1, 0)),
				metadata(map[int32]string{1: "//app:lib"}),
			}},
			wantError: true,
		},
		{
			name: "changed target without a target fails",
			stream: &streamFixture{responses: []*tangopb.GetChangedTargetsResponse{
				changedTargets(target(tangopb.CHANGE_TYPE_NEW, 0, 0, 0)),
				metadata(map[int32]string{}),
			}},
			wantError: true,
		},
		{
			name:                        "includes an added dependency once from split metadata",
			includeNewDependencyTargets: true,
			stream: &streamFixture{responses: []*tangopb.GetChangedTargetsResponse{
				changedTargets(edgeChange),
				metadata(map[int32]string{1: "//app:lib", 3: "//app:previous"}),
				metadata(map[int32]string{4: "//app:dependency"}),
				metadata(nil),
			}},
			want: []tango.LabelDistance{{Label: "//app:lib", Distance: 1}, {Label: "//app:dependency", Distance: 0}},
		},
		{
			name: "by default it does not require dependency labels or old nodes",
			stream: &streamFixture{responses: []*tangopb.GetChangedTargetsResponse{
				changedTargets(edgeChange, target(tangopb.CHANGE_TYPE_CHANGED, 0, 2, 1)),
				metadata(map[int32]string{1: "//app:lib", 2: "//app:other"}),
			}},
			want: []tango.LabelDistance{{Label: "//app:lib", Distance: 1}, {Label: "//app:other", Distance: 1}},
		},
		{
			name:                        "preserves distance for a dependency already affected",
			includeNewDependencyTargets: true,
			stream: &streamFixture{responses: []*tangopb.GetChangedTargetsResponse{
				changedTargets(edgeChange),
				changedTargets(target(tangopb.CHANGE_TYPE_CHANGED, 4, 4, 2)),
				metadata(map[int32]string{1: "//app:lib", 4: "//app:dependency"}),
			}},
			want: []tango.LabelDistance{{Label: "//app:lib", Distance: 1}, {Label: "//app:dependency", Distance: 2}},
		},
		{
			name:                        "includes new source edges but not deleted unchanged or removed edges",
			includeNewDependencyTargets: true,
			stream: &streamFixture{responses: []*tangopb.GetChangedTargetsResponse{
				changedTargets(
					targetWithDependencies(tangopb.CHANGE_TYPE_CHANGED, 1, 1, 0, []int32{3, 4, 5}, []int32{5, 3}),
					targetWithDependencies(tangopb.CHANGE_TYPE_NEW, 0, 2, 0, nil, []int32{6}),
					targetWithDependencies(tangopb.CHANGE_TYPE_DELETED, 7, 0, 0, []int32{8}, nil),
					targetWithDependencies(tangopb.CHANGE_TYPE_CHANGED, 9, 9, 1, nil, []int32{10}),
				),
				metadata(map[int32]string{
					1: "//app:existing", 2: "//app:new", 6: "//app:new_dependency",
					7: "//app:deleted", 9: "//app:changed", 10: "//app:destination",
				}),
			}},
			want: []tango.LabelDistance{
				{Label: "//app:existing", Distance: 0},
				{Label: "//app:new", Distance: 0},
				{Label: "//app:deleted", Distance: 0},
				{Label: "//app:changed", Distance: 1},
				{Label: "//app:new_dependency", Distance: 0},
				{Label: "//app:destination", Distance: 0},
			},
		},
		{
			name:                        "without an old node a changed target cannot supply new dependency edges",
			includeNewDependencyTargets: true,
			stream: &streamFixture{responses: []*tangopb.GetChangedTargetsResponse{
				changedTargets(target(tangopb.CHANGE_TYPE_CHANGED, 0, 1, 0)),
				metadata(map[int32]string{1: "//app:lib"}),
			}},
			wantError: true,
		},
		{
			name:                        "without an added destination label no partial results are returned",
			includeNewDependencyTargets: true,
			stream: &streamFixture{responses: []*tangopb.GetChangedTargetsResponse{
				changedTargets(edgeChange),
				metadata(map[int32]string{1: "//app:lib", 3: "//app:previous"}),
			}},
			wantError: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			closed := false
			var stream tangopb.TangoServiceGetChangedTargetsYARPCClient
			if tt.stream != nil {
				responseStream := NewMockTangoServiceGetChangedTargetsYARPCClient(ctrl)
				responseStream.EXPECT().Context().Return(context.Background()).AnyTimes()
				responseStream.EXPECT().CloseSend().DoAndReturn(func(...yarpc.StreamOption) error { closed = true; return nil }).AnyTimes()
				index := 0
				responseStream.EXPECT().Recv().DoAndReturn(func(...yarpc.StreamOption) (*tangopb.GetChangedTargetsResponse, error) {
					if index < len(tt.stream.responses) {
						response := tt.stream.responses[index]
						index++
						return response, nil
					}
					if tt.stream.endErr != nil {
						return nil, tt.stream.endErr
					}
					return nil, io.EOF
				}).AnyTimes()
				stream = responseStream
			}
			fake := NewMockTangoYARPCClient(ctrl)
			fake.EXPECT().GetChangedTargets(gomock.Any(), gomock.Any()).Return(stream, tt.openErr).AnyTimes()
			c := New(fake, Config{
				Remote:                      "org/repo",
				Strategy:                    tangopb.COMPUTATION_STRATEGY_NATIVE,
				IncludeNewDependencyTargets: tt.includeNewDependencyTargets,
			})

			got, err := c.ChangedTargets(context.Background(), tango.ChangedTargetsRequest{
				BaseRevision: testBaseRevision,
				ChangeURIs:   []string{"u1", "u2"},
			})

			if tt.stream != nil {
				assert.True(t, closed)
			}
			if tt.wantError {
				require.Error(t, err)
				assert.Nil(t, got)
				return
			}
			require.NoError(t, err)
			assert.ElementsMatch(t, tt.want, got)
		})
	}
}

func TestClient_ChangedTargets_Request(t *testing.T) {
	ctrl := gomock.NewController(t)
	stream := NewMockTangoServiceGetChangedTargetsYARPCClient(ctrl)
	gomock.InOrder(
		stream.EXPECT().Recv().Return(metadata(nil), nil),
		stream.EXPECT().Recv().Return(nil, io.EOF),
	)
	stream.EXPECT().CloseSend().Return(nil).AnyTimes()
	var request *tangopb.GetChangedTargetsRequest
	fake := NewMockTangoYARPCClient(ctrl)
	fake.EXPECT().GetChangedTargets(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, value *tangopb.GetChangedTargetsRequest, _ ...yarpc.CallOption) (tangopb.TangoServiceGetChangedTargetsYARPCClient, error) {
		request = value
		return stream, nil
	}).AnyTimes()
	c := New(fake, Config{Remote: "org/repo", Strategy: tangopb.COMPUTATION_STRATEGY_NATIVE})

	_, err := c.ChangedTargets(context.Background(), tango.ChangedTargetsRequest{
		BaseRevision: testBaseRevision,
		ChangeURIs:   []string{"u1", "u2"},
	})

	require.NoError(t, err)
	assert.Equal(t, &tangopb.GetChangedTargetsRequest{
		FirstRevision: &tangopb.BuildDescription{
			Remote:   "org/repo",
			BaseSha:  testBaseRevision,
			Requests: []*tangopb.Request{},
			Strategy: tangopb.COMPUTATION_STRATEGY_NATIVE,
		},
		SecondRevision: &tangopb.BuildDescription{
			Remote:   "org/repo",
			BaseSha:  testBaseRevision,
			Requests: []*tangopb.Request{{Url: "u1"}, {Url: "u2"}},
			Strategy: tangopb.COMPUTATION_STRATEGY_NATIVE,
		},
		OutputConfig: &tangopb.OutputConfig{MaxDistance: -1},
	}, request)
}

func TestAnalyzer_OverlapsNewDependencyDestination(t *testing.T) {
	edgeBatch := entity.Batch{ID: "1", Queue: "example"}
	editedBatch := entity.Batch{ID: "2", Queue: edgeBatch.Queue}
	for _, tt := range []struct {
		name      string
		enabled   bool
		editFirst bool
	}{
		{name: "disabled"},
		{name: "disabled edit first", editFirst: true},
		{name: "enabled", enabled: true},
		{name: "enabled edit first", enabled: true, editFirst: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			rpc := NewMockTangoYARPCClient(ctrl)
			changes := changesetmock.NewMockResolver(ctrl)
			revisions := baserevisionmock.NewMockResolver(ctrl)
			revisions.EXPECT().Resolve(gomock.Any(), edgeBatch.Queue).Return(testBaseRevision, nil).Times(2)

			expectTargets := func(batch entity.Batch, response *tangopb.GetChangedTargetsResponse, labels map[int32]string) {
				changes.EXPECT().ChangesForBatch(gomock.Any(), batch).Return([]change.Change{{URIs: []string{batch.ID}}}, nil)
				stream := NewMockTangoServiceGetChangedTargetsYARPCClient(ctrl)
				gomock.InOrder(
					stream.EXPECT().Recv().Return(response, nil),
					stream.EXPECT().Recv().Return(metadata(labels), nil),
					stream.EXPECT().Recv().Return(nil, io.EOF),
				)
				stream.EXPECT().CloseSend().Return(nil)
				rpc.EXPECT().GetChangedTargets(gomock.Any(), gomock.Cond(func(req *tangopb.GetChangedTargetsRequest) bool {
					requests := req.GetSecondRevision().GetRequests()
					return len(requests) == 1 && requests[0].GetUrl() == batch.ID
				})).Return(stream, nil)
			}
			expectTargets(edgeBatch, changedTargets(targetWithDependencies(tangopb.CHANGE_TYPE_CHANGED, 1, 1, 0, nil, []int32{4})),
				map[int32]string{1: "//app:source", 4: "//app:dependency"})
			expectTargets(editedBatch, changedTargets(target(tangopb.CHANGE_TYPE_CHANGED, 2, 2, 0)),
				map[int32]string{2: "//app:dependency"})

			recorded := make(map[string]tango.TargetSignature)
			store := tango.NewMockSignatureStore(ctrl)
			store.EXPECT().Get(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, id string) (tango.TargetSignature, bool, error) {
				signature, found := recorded[id]
				return signature, found, nil
			}).AnyTimes()
			store.EXPECT().Create(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, signature tango.TargetSignature) error {
				recorded[signature.BatchID] = signature
				return nil
			}).Times(2)
			connection := &Connection{client: rpc}
			targets, err := connection.ChangedTargetsClient("org/repo", "native", WithNewDependencyTargets(tt.enabled))
			require.NoError(t, err)
			analyzer := tango.New(tango.Params{
				Client: targets, Cache: tango.NewSignatureCache(0), Signatures: store, Changes: changes, BaseRevisions: revisions,
			})

			first, second := edgeBatch, editedBatch
			if tt.editFirst {
				first, second = second, first
			}
			conflicts, err := analyzer.Analyze(t.Context(), first, nil)
			require.NoError(t, err)
			assert.Empty(t, conflicts)
			var want []entity.Conflict
			if tt.enabled {
				want = []entity.Conflict{{BatchID: first.ID, Type: entity.ConflictTypeTargetOverlap}}
			}
			for range 2 { // A cold replay uses only the recorded signatures, not Tango.
				conflicts, err := analyzer.Analyze(t.Context(), second, []entity.Batch{first})
				require.NoError(t, err)
				assert.Equal(t, want, conflicts)
			}
		})
	}
}

func TestClient_ChangedTargets_Metrics(t *testing.T) {
	const remote = "remote=org/repo"
	tests := []struct {
		name       string
		responses  []*tangopb.GetChangedTargetsResponse
		openErr    error
		streamErr  error
		wantResult string
	}{
		{
			name: "a successful call",
			responses: []*tangopb.GetChangedTargetsResponse{
				changedTargets(target(tangopb.CHANGE_TYPE_CHANGED, 1, 1, 0)),
				metadata(map[int32]string{1: "//app:lib"}),
			},
			wantResult: "success",
		},
		{
			name:       "a request that cannot be opened",
			openErr:    errTestFailure,
			wantResult: "error",
		},
		{
			name:       "a stream that fails part-way",
			streamErr:  errTestFailure,
			wantResult: "error",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			scope := tally.NewTestScope("", nil)
			ctrl := gomock.NewController(t)
			stream := NewMockTangoServiceGetChangedTargetsYARPCClient(ctrl)
			stream.EXPECT().CloseSend().Return(nil).AnyTimes()
			index := 0
			stream.EXPECT().Recv().DoAndReturn(func(...yarpc.StreamOption) (*tangopb.GetChangedTargetsResponse, error) {
				if index < len(tt.responses) {
					response := tt.responses[index]
					index++
					return response, nil
				}
				if tt.streamErr != nil {
					return nil, tt.streamErr
				}
				return nil, io.EOF
			}).AnyTimes()
			fake := NewMockTangoYARPCClient(ctrl)
			fake.EXPECT().GetChangedTargets(gomock.Any(), gomock.Any()).Return(stream, tt.openErr).AnyTimes()
			c := New(fake, Config{Remote: "org/repo", Strategy: tangopb.COMPUTATION_STRATEGY_NATIVE, MetricsScope: scope})

			_, _ = c.ChangedTargets(context.Background(), tango.ChangedTargetsRequest{BaseRevision: testBaseRevision})

			snapshot := scope.Snapshot()
			require.Contains(t, snapshot.Counters(), "tango_client.changed_targets.start+"+remote)
			assert.Equal(t, int64(1), snapshot.Counters()["tango_client.changed_targets.start+"+remote].Value())
			assert.Contains(t, snapshot.Histograms(), "tango_client.changed_targets.finish+"+remote+",result="+tt.wantResult)
		})
	}
}
