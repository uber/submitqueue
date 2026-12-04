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

import "strings"

// FailureCategory is the kind of failure that ended a request in error, as a
// user would act on it. The empty value means the failure was not classified.
type FailureCategory string

const (
	// FailureCategoryUnknown means the failure was not classified.
	FailureCategoryUnknown FailureCategory = ""
	// FailureCategoryDuplicate means another in-flight request already holds one of the request's changes.
	FailureCategoryDuplicate FailureCategory = "duplicate"
	// FailureCategoryValidationRejected means a validation rule rejected the request.
	FailureCategoryValidationRejected FailureCategory = "validation_rejected"
	// FailureCategoryBuildFailed means no build that could land the request passed.
	FailureCategoryBuildFailed FailureCategory = "build_failed"
	// FailureCategoryMergeConflict means the request's changes do not apply cleanly onto the target
	// branch; the author has to rebase before it can land.
	FailureCategoryMergeConflict FailureCategory = "merge_conflict"
	// FailureCategoryLandFailed means merging the request into the target branch failed or was refused
	// for a reason other than a conflict.
	FailureCategoryLandFailed FailureCategory = "land_failed"
	// FailureCategoryInternalError means SubmitQueue itself could not finish processing the request.
	FailureCategoryInternalError FailureCategory = "internal_error"
)

// RequestLogMetadataKeyFailureCategory is the request log metadata key holding an
// error status's FailureCategory. It is absent when the failure was not classified.
const RequestLogMetadataKeyFailureCategory = "failure_category"

// RequestLogMetadataKeyDuplicateOf is the request log metadata key holding the
// ID of the in-flight request that a FailureCategoryDuplicate request duplicates.
const RequestLogMetadataKeyDuplicateOf = "duplicate_of"

// RequestLogMetadataKeyConflictingFiles is the request log metadata key holding
// a FailureCategoryMergeConflict request's conflicting paths, as written by
// JoinConflictingFiles. It is absent when the merge backend could not tell.
const RequestLogMetadataKeyConflictingFiles = "conflicting_files"

// MaxConflictingFiles bounds how many conflicting paths a request records.
const MaxConflictingFiles = 10

// JoinConflictingFiles encodes at most MaxConflictingFiles paths, one per line,
// for RequestLogMetadataKeyConflictingFiles.
func JoinConflictingFiles(files []string) string {
	if len(files) > MaxConflictingFiles {
		files = files[:MaxConflictingFiles]
	}
	return strings.Join(files, "\n")
}

// SplitConflictingFiles decodes a JoinConflictingFiles value.
func SplitConflictingFiles(value string) []string {
	if value == "" {
		return nil
	}
	return strings.Split(value, "\n")
}

// FailureCategoryMetadata returns metadata with category recorded under
// RequestLogMetadataKeyFailureCategory, leaving metadata itself unchanged. An
// unknown category records nothing.
func FailureCategoryMetadata(metadata map[string]string, category FailureCategory) map[string]string {
	withCategory := make(map[string]string, len(metadata)+1)
	for key, value := range metadata {
		withCategory[key] = value
	}
	if category != FailureCategoryUnknown {
		withCategory[RequestLogMetadataKeyFailureCategory] = string(category)
	}
	return withCategory
}
