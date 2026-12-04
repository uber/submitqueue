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

package entity

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestFailureCategoryMetadata(t *testing.T) {
	tests := []struct {
		name     string
		metadata map[string]string
		category FailureCategory
		want     map[string]string
	}{
		{name: "no metadata", category: FailureCategoryBuildFailed, want: map[string]string{RequestLogMetadataKeyFailureCategory: "build_failed"}},
		{name: "adds to existing metadata", metadata: map[string]string{"batch_id": "b1"}, category: FailureCategoryLandFailed, want: map[string]string{"batch_id": "b1", RequestLogMetadataKeyFailureCategory: "land_failed"}},
		{name: "unknown category records nothing", metadata: map[string]string{"batch_id": "b1"}, want: map[string]string{"batch_id": "b1"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			original := map[string]string{}
			for key, value := range tt.metadata {
				original[key] = value
			}

			assert.Equal(t, tt.want, FailureCategoryMetadata(tt.metadata, tt.category))
			if tt.metadata != nil {
				assert.Equal(t, original, tt.metadata)
			}
		})
	}
}

func TestConflictingFiles(t *testing.T) {
	many := make([]string, MaxConflictingFiles+2)
	for i := range many {
		many[i] = fmt.Sprintf("f%d.go", i)
	}
	tests := []struct {
		name  string
		files []string
		want  []string
	}{
		{name: "none"},
		{name: "a few", files: []string{"a.go", "dir/b.go"}, want: []string{"a.go", "dir/b.go"}},
		{name: "capped", files: many, want: many[:MaxConflictingFiles]},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, SplitConflictingFiles(JoinConflictingFiles(tt.files)))
		})
	}
}
