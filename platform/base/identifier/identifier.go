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

// Package identifier defines the ASCII alphabet for queue names and opaque identifiers.
package identifier

import (
	"errors"
	"fmt"
	"unicode/utf8"
)

// MaxQueueNameLength is the maximum byte length of a domain queue name.
const MaxQueueNameLength = 64

// ValidateQueueName validates a domain queue name, not a generic message-queue identifier.
func ValidateQueueName(value string) error {
	return ValidateSlug(value, MaxQueueNameLength)
}

// ValidateSlug requires 1 to limit ASCII bytes from [a-z0-9_-].
// Alphabet errors report the first offending byte position, starting at one.
func ValidateSlug(value string, limit int) error {
	if len(value) == 0 {
		return errors.New("must not be empty")
	}
	if len(value) > limit {
		return fmt.Errorf("must be at most %d bytes (got %d)", limit, len(value))
	}
	for i, r := range value {
		if r >= 'a' && r <= 'z' || r >= '0' && r <= '9' || r == '_' || r == '-' {
			continue
		}
		if r == utf8.RuneError {
			if _, size := utf8.DecodeRuneInString(value[i:]); size == 1 {
				return fmt.Errorf("invalid UTF-8 byte %q at byte position %d", value[i:i+1], i+1)
			}
		}
		return fmt.Errorf("invalid character %q at byte position %d", r, i+1)
	}
	return nil
}
