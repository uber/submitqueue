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

package batch

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/uber/submitqueue/submitqueue/core/topickey"
	"github.com/uber/submitqueue/submitqueue/entity"
)

func TestFailure_ConcludeMetadata(t *testing.T) {
	tests := []struct {
		name         string
		failure      Failure
		wantMetadata map[string]string
	}{
		{name: "no failure", failure: Failure{}},
		{
			name:    "a reason and a category",
			failure: Failure{Reason: "land failed", Category: entity.FailureCategoryLandFailed},
			wantMetadata: map[string]string{
				topickey.MetadataKeyFailureReason:   "land failed",
				topickey.MetadataKeyFailureCategory: "land_failed",
			},
		},
		{
			name: "a conflict with its files",
			failure: Failure{
				Reason:   "merge conflict",
				Category: entity.FailureCategoryMergeConflict,
				Details:  map[string]string{entity.RequestLogMetadataKeyConflictingFiles: "a.go\nb.go"},
			},
			wantMetadata: map[string]string{
				topickey.MetadataKeyFailureReason:    "merge conflict",
				topickey.MetadataKeyFailureCategory:  "merge_conflict",
				topickey.MetadataKeyConflictingFiles: "a.go\nb.go",
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			metadata := tt.failure.ConcludeMetadata()

			assert.Equal(t, tt.wantMetadata, metadata)
			if tt.failure.Reason != "" {
				assert.Equal(t, tt.failure, FailureFromConcludeMetadata(metadata))
			}
		})
	}
}

func TestStage(t *testing.T) {
	tests := []struct {
		name      string
		state     entity.BatchState
		wantStage entity.RequestStatus
		wantOK    bool
	}{
		{name: "creating", state: entity.BatchStateCreating, wantStage: entity.RequestStatusBatching, wantOK: true},
		{name: "created", state: entity.BatchStateCreated, wantStage: entity.RequestStatusBatched, wantOK: true},
		{name: "speculating", state: entity.BatchStateSpeculating, wantStage: entity.RequestStatusSpeculating, wantOK: true},
		{name: "landing", state: entity.BatchStateLanding, wantStage: entity.RequestStatusLanding, wantOK: true},
		{name: "cancelling keeps no record of the state before it", state: entity.BatchStateCancelling},
		{name: "a terminal state", state: entity.BatchStateFailed},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			stage, ok := Stage(tt.state)

			assert.Equal(t, tt.wantOK, ok)
			assert.Equal(t, tt.wantStage, stage)
		})
	}
}

func TestStageConcludeMetadata(t *testing.T) {
	tests := []struct {
		name     string
		metadata map[string]string
	}{
		{name: "alone, on a landed or cancelled conclude", metadata: nil},
		{name: "beside a failure", metadata: Failure{Reason: "land failed", Category: entity.FailureCategoryLandFailed}.ConcludeMetadata()},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			metadata := StageConcludeMetadata(tt.metadata, entity.RequestStatusLanding)

			assert.Equal(t, entity.RequestStatusLanding, StageFromConcludeMetadata(metadata))
			assert.Equal(t, FailureFromConcludeMetadata(tt.metadata), FailureFromConcludeMetadata(metadata))
			assert.NotContains(t, tt.metadata, topickey.MetadataKeyStage, "the caller's metadata is unchanged")
		})
	}
}
