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

package greenproject

import (
	"context"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/uber/submitqueue/stovepipe/extension/sourcecontrol"
	sourcemock "github.com/uber/submitqueue/stovepipe/extension/sourcecontrol/mock"
	"go.uber.org/mock/gomock"
)

func TestLocateTrunkChangeEnforcesStorageKeyBounds(t *testing.T) {
	ctx := context.Background()
	provider := sourcemock.NewMockSourceControl(gomock.NewController(t))
	valid := sourcecontrol.TrunkPosition{Lineage: strings.Repeat("a", sourcecontrol.MaxTrunkLineageBytes), Position: 1}
	provider.EXPECT().TrunkPosition(ctx, "valid").Return(valid, nil)
	provider.EXPECT().TrunkPosition(ctx, "oversized").Return(sourcecontrol.TrunkPosition{Lineage: valid.Lineage + "a", Position: 1}, nil)
	got, err := LocateTrunkChange(ctx, provider, "valid")
	require.NoError(t, err)
	require.Equal(t, valid, got)
	_, err = LocateTrunkChange(ctx, provider, "oversized")
	require.ErrorIs(t, err, ErrInvalidTrunkPosition)
}
