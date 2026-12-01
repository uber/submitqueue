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

package merger

import (
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	runwaypb "github.com/uber/submitqueue/api/runway/messagequeue/protopb"
)

func TestFailureKind(t *testing.T) {
	tests := []struct {
		name         string
		err          error
		wantKind     runwaypb.FailureKind
		wantFiles    []string
		wantTerminal bool
	}{
		{name: "conflict", err: fmt.Errorf("%w: git merge abc", ErrConflict), wantKind: runwaypb.FailureKind_FAILURE_KIND_CONFLICT, wantTerminal: true},
		{
			name:         "conflict naming its files",
			err:          fmt.Errorf("step 1: %w", &ConflictError{Files: []string{"a.go", "b/c.go"}, Err: fmt.Errorf("%w: git merge abc", ErrConflict)}),
			wantKind:     runwaypb.FailureKind_FAILURE_KIND_CONFLICT,
			wantFiles:    []string{"a.go", "b/c.go"},
			wantTerminal: true,
		},
		{name: "invalid request", err: fmt.Errorf("%w: unknown strategy", ErrInvalidRequest), wantKind: runwaypb.FailureKind_FAILURE_KIND_INVALID_REQUEST, wantTerminal: true},
		{name: "rejected", err: fmt.Errorf("%w: promote target is not a fast-forward", ErrRejected), wantKind: runwaypb.FailureKind_FAILURE_KIND_UNSPECIFIED, wantTerminal: true},
		{name: "other error", err: errors.New("push rejected"), wantKind: runwaypb.FailureKind_FAILURE_KIND_UNSPECIFIED},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.wantKind, FailureKind(tt.err))
			assert.Equal(t, tt.wantFiles, ConflictingFiles(tt.err))
			assert.Equal(t, tt.wantTerminal, IsTerminal(tt.err))
		})
	}
}
