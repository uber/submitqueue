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
	"testing"

	"github.com/stretchr/testify/assert"
	runwaymq "github.com/uber/submitqueue/api/runway/messagequeue"
	runwaypb "github.com/uber/submitqueue/api/runway/messagequeue/protopb"
	"github.com/uber/submitqueue/submitqueue/entity"
)

func TestLandFailure(t *testing.T) {
	tests := []struct {
		name         string
		result       *runwaymq.MergeResult
		wantCategory entity.FailureCategory
		wantDetails  map[string]string
	}{
		{
			name:         "conflict naming its files",
			result:       &runwaymq.MergeResult{FailureKind: runwaypb.FailureKind_FAILURE_KIND_CONFLICT, ConflictingFiles: []string{"a.go", "b.go"}},
			wantCategory: entity.FailureCategoryMergeConflict,
			wantDetails:  map[string]string{entity.RequestLogMetadataKeyConflictingFiles: "a.go\nb.go"},
		},
		{
			name:         "conflict without files",
			result:       &runwaymq.MergeResult{FailureKind: runwaypb.FailureKind_FAILURE_KIND_CONFLICT},
			wantCategory: entity.FailureCategoryMergeConflict,
		},
		{
			name:         "invalid request",
			result:       &runwaymq.MergeResult{FailureKind: runwaypb.FailureKind_FAILURE_KIND_INVALID_REQUEST},
			wantCategory: entity.FailureCategoryLandFailed,
		},
		{
			name:         "unclassified failure",
			result:       &runwaymq.MergeResult{},
			wantCategory: entity.FailureCategoryLandFailed,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			category, details := LandFailure(tt.result)
			assert.Equal(t, tt.wantCategory, category)
			assert.Equal(t, tt.wantDetails, details)
		})
	}
}
