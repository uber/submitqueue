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

package progress

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestFuncForwardsReportsToCaller(t *testing.T) {
	for _, tt := range []struct {
		name      string
		cancelled bool
		cause     error
	}{
		{name: "completed work"},
		{name: "action failure", cause: errors.New("action failed")},
		{name: "caller decides how to handle cancellation", cancelled: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if tt.cancelled {
				cancel()
			}
			calls := 0
			var reporter Reporter = Func(func(received context.Context) error {
				require.Same(t, ctx, received)
				calls++
				return tt.cause
			})

			err := reporter.Checkpoint(ctx)

			if tt.cause == nil {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, tt.cause)
			}
			require.Equal(t, 1, calls)
		})
	}
}
