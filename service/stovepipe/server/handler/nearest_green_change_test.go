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

package handler

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	pb "github.com/uber/submitqueue/api/stovepipe/protopb"
	"github.com/uber/submitqueue/stovepipe/controller"
	"github.com/uber/submitqueue/stovepipe/entity"
	"github.com/uber/submitqueue/stovepipe/extension/sourcecontrol"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type nearestGreenLookupFunc func(context.Context, entity.NearestGreenChangeRequest) (entity.NearestGreenChangeResult, error)

func (f nearestGreenLookupFunc) GetNearestGreenChange(ctx context.Context, req entity.NearestGreenChangeRequest) (entity.NearestGreenChangeResult, error) {
	return f(ctx, req)
}

func TestGetNearestGreenChange(t *testing.T) {
	for _, tt := range []struct {
		name   string
		result entity.NearestGreenChangeResult
		err    error
		code   codes.Code
	}{
		{name: "match", result: entity.NearestGreenChangeResult{ChangeURI: "B", RequestID: "42"}},
		{name: "no match"},
		{name: "invalid selectors", err: controller.ErrInvalidRequest, code: codes.InvalidArgument},
		{name: "off trunk", err: sourcecontrol.ErrNotFound, code: codes.NotFound},
		{name: "position map lag is retryable", err: sourcecontrol.WrapTrunkPositionUnavailable(errors.New("lagging")), code: codes.Unavailable},
		{name: "unexpected error is sanitized", err: errors.New("backend diagnostic"), code: codes.Internal},
	} {
		t.Run(tt.name, func(t *testing.T) {
			srv := &StovepipeServer{nearestGreenController: nearestGreenLookupFunc(func(_ context.Context, req entity.NearestGreenChangeRequest) (entity.NearestGreenChangeResult, error) {
				require.Equal(t, entity.NearestGreenChangeRequest{Queue: "queue", ChangeURI: "A", Project: "payments"}, req)
				return tt.result, tt.err
			})}
			got, err := srv.GetNearestGreenChange(context.Background(), &pb.GetNearestGreenChangeRequest{Queue: "queue", ChangeUri: "A", Project: "payments"})
			require.Equal(t, tt.code, status.Code(err))
			if tt.code == codes.Internal {
				require.Equal(t, "nearest green change lookup failed", status.Convert(err).Message())
			}
			if tt.err == nil {
				if tt.result.ChangeURI == "" {
					require.Nil(t, got.GetMatch(), "no match must leave the result unset")
					return
				}
				require.Equal(t, tt.result.ChangeURI, got.GetMatch().GetChangeUri())
				require.Equal(t, tt.result.RequestID, got.GetMatch().GetRequestId())
			}
		})
	}
}
