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
	"github.com/uber/submitqueue/submitqueue/entity"
	"github.com/uber/submitqueue/submitqueue/extension/storage"
	storagemock "github.com/uber/submitqueue/submitqueue/extension/storage/mock"
	"go.uber.org/mock/gomock"
)

func TestEnsureChangeRequestMappings(t *testing.T) {
	shaA, shaB := strings.Repeat("a", 40), strings.Repeat("b", 40)
	logical := "github://github.example.com/team/repo/pull/1"
	summary := entity.RequestSummary{Queue: "q", RequestID: "7", ReceivedAtMs: 100, ChangeURIs: []string{logical + "/" + shaA, logical + "/" + shaA + "?test=true", logical + "/" + shaB, "custom://provider/1"}}
	for _, duplicate := range []bool{false, true} {
		t.Run(map[bool]string{false: "new", true: "redelivery"}[duplicate], func(t *testing.T) {
			store := storagemock.NewMockChangeRequestStore(gomock.NewController(t))
			var err error
			if duplicate {
				err = storage.ErrAlreadyExists
			}
			for _, version := range []string{"", shaA, shaB} {
				store.EXPECT().Create(gomock.Any(), entity.ChangeRequest{Queue: "q", RequestID: "7", ReceivedAtMs: 100, ChangeURI: logical, ChangeVersion: version}).Return(err)
			}
			require.NoError(t, ensureChangeRequestMappings(context.Background(), store, summary))
		})
	}
	t.Run("partial failure is retried with the same immutable keys", func(t *testing.T) {
		store := storagemock.NewMockChangeRequestStore(gomock.NewController(t))
		writeErr := errors.New("write failed")
		first := entity.ChangeRequest{Queue: "q", RequestID: "7", ReceivedAtMs: 100, ChangeURI: logical}
		pin := first
		pin.ChangeVersion = shaA
		gomock.InOrder(store.EXPECT().Create(gomock.Any(), first).Return(storage.ErrAlreadyExists), store.EXPECT().Create(gomock.Any(), pin).Return(writeErr))
		require.ErrorIs(t, ensureChangeRequestMappings(context.Background(), store, summary), writeErr)
	})
}
