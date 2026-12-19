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
	"bytes"
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCaptureLimitsSubprocessOutput(t *testing.T) {
	if os.Getenv("SQ_LAB_TEST_OVERFLOW_CHILD") == "1" {
		chunk := strings.Repeat("x", 32*1024)
		for i := 0; i <= commandOutputLimit/len(chunk); i++ {
			if _, err := os.Stdout.WriteString(chunk); err != nil {
				os.Exit(2)
			}
		}
		os.Exit(0)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	env := append(os.Environ(), "SQ_LAB_TEST_OVERFLOW_CHILD=1")
	args := []string{"-test.run=^TestCaptureLimitsSubprocessOutput$"}
	var out boundedBuffer
	cmd := processCommand(ctx, os.Args[0], "", env, args...)
	cmd.Stdout = &out
	require.NoError(t, cmd.Run())
	assert.Len(t, out.Bytes(), commandOutputLimit)
	assert.True(t, out.overflow)
	assert.True(t, bytes.HasPrefix(out.Bytes(), []byte("xxxx")))
	_, err := captureCommand(ctx, os.Args[0], "", env, nil, args...)
	require.ErrorContains(t, err, "command output exceeded its limit")
}
