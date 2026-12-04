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
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/uber-go/tally"
	"github.com/uber/tango/tangopb"
	"go.uber.org/mock/gomock"
	"go.uber.org/yarpc"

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

func TestClient_ChangedTargets(t *testing.T) {
	tests := []struct {
		name      string
		stream    *streamFixture
		openErr   error
		want      []tango.LabelDistance
		wantError bool
	}{
		{
			name: "labels targets across stream chunks",
			stream: &streamFixture{responses: []*tangopb.GetChangedTargetsResponse{
				changedTargets(target(tangopb.CHANGE_TYPE_CHANGED, 1, 1, 0), target(tangopb.CHANGE_TYPE_NEW, 0, 2, 0)),
				changedTargets(target(tangopb.CHANGE_TYPE_CHANGED, 3, 3, 2)),
				metadata(map[int32]string{1: "//app:lib", 2: "//app:new", 3: "//app:bin"}),
			}},
			want: []tango.LabelDistance{
				{Label: "//app:lib", Distance: 0},
				{Label: "//app:new", Distance: 0},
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
			name:   "empty result is valid",
			stream: &streamFixture{},
			want:   []tango.LabelDistance{},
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
			name: "changed target without a target fails",
			stream: &streamFixture{responses: []*tangopb.GetChangedTargetsResponse{
				changedTargets(target(tangopb.CHANGE_TYPE_NEW, 0, 0, 0)),
				metadata(map[int32]string{}),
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
			c := New(fake, Config{Remote: "org/repo", Strategy: tangopb.COMPUTATION_STRATEGY_NATIVE})

			got, err := c.ChangedTargets(context.Background(), tango.ChangedTargetsRequest{
				BaseRevision: testBaseRevision,
				ChangeURIs:   []string{"u1", "u2"},
			})

			if tt.stream != nil {
				assert.True(t, closed)
			}
			if tt.wantError {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestClient_ChangedTargets_Request(t *testing.T) {
	ctrl := gomock.NewController(t)
	stream := NewMockTangoServiceGetChangedTargetsYARPCClient(ctrl)
	stream.EXPECT().Recv().Return(nil, io.EOF).AnyTimes()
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

func TestClient_ChangedTargets_Deadline(t *testing.T) {
	t.Run("keeps the earlier caller deadline", func(t *testing.T) {
		caller, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		deadline, _ := caller.Deadline()
		fake := NewMockTangoYARPCClient(gomock.NewController(t))
		fake.EXPECT().GetChangedTargets(gomock.Any(), gomock.Any()).DoAndReturn(
			func(ctx context.Context, _ *tangopb.GetChangedTargetsRequest, _ ...yarpc.CallOption) (tangopb.TangoServiceGetChangedTargetsYARPCClient, error) {
				got, ok := ctx.Deadline()
				assert.True(t, ok)
				assert.Equal(t, deadline, got)
				return nil, errTestFailure
			},
		)

		c := New(fake, Config{RequestTimeout: time.Hour})
		_, err := c.ChangedTargets(caller, tango.ChangedTargetsRequest{})
		require.ErrorIs(t, err, errTestFailure)
	})

	tests := []struct {
		name         string
		caller       func(*testing.T) (context.Context, context.CancelFunc)
		transportErr error
		wantErr      error
		localExpiry  bool
	}{
		{
			name: "elapsed local deadline on stream open",
			caller: func(t *testing.T) (context.Context, context.CancelFunc) {
				return context.WithDeadline(t.Context(), time.Now().Add(-time.Hour))
			},
			transportErr: errTestFailure,
			wantErr:      context.DeadlineExceeded,
			localExpiry:  true,
		},
		{
			name: "cancelled caller on stream open",
			caller: func(t *testing.T) (context.Context, context.CancelFunc) {
				ctx, cancel := context.WithCancel(t.Context())
				cancel()
				return ctx, cancel
			},
			transportErr: errTestFailure,
			wantErr:      context.Canceled,
		},
		{
			name: "remote timeout without an elapsed local context",
			caller: func(t *testing.T) (context.Context, context.CancelFunc) {
				return context.WithCancel(t.Context())
			},
			transportErr: context.DeadlineExceeded,
			wantErr:      context.DeadlineExceeded,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := tt.caller(t)
			defer cancel()
			fake := NewMockTangoYARPCClient(gomock.NewController(t))
			fake.EXPECT().GetChangedTargets(gomock.Any(), gomock.Any()).Return(nil, tt.transportErr)

			c := New(fake, Config{RequestTimeout: time.Hour})
			got, err := c.ChangedTargets(ctx, tango.ChangedTargetsRequest{})
			require.ErrorIs(t, err, tt.wantErr)
			assert.Nil(t, got)
			assert.Equal(t, tt.localExpiry, errors.Is(err, ErrChangedTargetsDeadline))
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
