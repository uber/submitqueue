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
	"cmp"
	"fmt"
	"strconv"
)

// ValidateRequestID rejects zero (the absence sentinel) and negative values.
func ValidateRequestID(id int64) error {
	if id <= 0 {
		return fmt.Errorf("request ID must be positive: %d", id)
	}
	return nil
}

// FormatRequestID renders the original key for text boundaries; zero remains absent.
func FormatRequestID(id int64) string {
	if id == 0 {
		return ""
	}
	return strconv.FormatInt(id, 10)
}

// CompareRequestID compares ingest order of two positive request IDs in the same queue.
func CompareRequestID(a, b int64) (int, error) {
	if err := ValidateRequestID(a); err != nil {
		return 0, err
	}
	if err := ValidateRequestID(b); err != nil {
		return 0, err
	}
	return cmp.Compare(a, b), nil
}
