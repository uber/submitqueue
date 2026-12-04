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
	runwaymq "github.com/uber/submitqueue/api/runway/messagequeue"
	runwaypb "github.com/uber/submitqueue/api/runway/messagequeue/protopb"
	"github.com/uber/submitqueue/submitqueue/entity"
)

// LandFailure classifies a failed merge result: a conflict the author has to
// rebase, with the conflicting paths when the merge backend named them, or any
// other land failure. details holds request log metadata beyond the category.
func LandFailure(result *runwaymq.MergeResult) (category entity.FailureCategory, details map[string]string) {
	if result.GetFailureKind() != runwaypb.FailureKind_FAILURE_KIND_CONFLICT {
		return entity.FailureCategoryLandFailed, nil
	}
	if files := result.GetConflictingFiles(); len(files) > 0 {
		details = map[string]string{entity.RequestLogMetadataKeyConflictingFiles: entity.JoinConflictingFiles(files)}
	}
	return entity.FailureCategoryMergeConflict, details
}
