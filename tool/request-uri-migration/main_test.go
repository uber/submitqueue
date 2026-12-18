// Copyright (c) 2025 Uber Technologies, Inc.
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
	"bytes"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestMigrationCLIRejectsUnfencedWritesAndMissingScope(t *testing.T) {
	for _, args := range [][]string{{"--mode=prepare"}, {"--mode=backfill", "--queue=q"}, {"--mode=verify-all"}, {"--mode=unknown"}, {"--mode=audit"}, {"--mode=audit", "--queue=q", "--batch-size=0"}, {"--mode=audit", "--queue=q", "--timeout=0s"}} {
		t.Run(strings.Join(args, " "), func(t *testing.T) {
			var out bytes.Buffer
			called := false
			err := run(args, func(string) string { called = true; return "" }, &out)
			require.Error(t, err)
			require.False(t, called, "invalid/fenceless commands must not access database credentials")
			require.Empty(t, out.String())
		})
	}
}
