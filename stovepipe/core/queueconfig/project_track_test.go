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

package queueconfig

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestProjectTrackValidate(t *testing.T) {
	defaults := defaultProjectTrack()
	require.Equal(t, int64(30_000), defaults.RecheckDelayMs)
	require.NoError(t, defaults.Validate())

	for _, value := range []int64{0, -1} {
		cfg := ProjectTrack{RecheckDelayMs: value}
		require.Error(t, cfg.Validate())
	}
}

func TestProjectTrackOverridesApply(t *testing.T) {
	delay := 25*time.Millisecond + 500*time.Microsecond
	zero := time.Duration(0)
	negative := -time.Millisecond
	submillisecond := 500 * time.Microsecond
	for _, tt := range []struct {
		name  string
		delay *time.Duration
		want  int64
	}{
		{"inherit", nil, 10},
		{"truncate milliseconds", &delay, 25},
		{"preserve zero", &zero, 0},
		{"preserve negative", &negative, -1},
		{"truncate submillisecond", &submillisecond, 0},
	} {
		t.Run(tt.name, func(t *testing.T) {
			base := ProjectTrack{RecheckDelayMs: 10}
			got := (ProjectTrackOverrides{RecheckDelay: tt.delay}).Apply(base)
			assert.Equal(t, tt.want, got.RecheckDelayMs)
			assert.Equal(t, int64(10), base.RecheckDelayMs)
		})
	}
}
