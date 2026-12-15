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
	"strings"

	"github.com/uber/submitqueue/platform/base/change"
)

// RequestURIKey is a typed, byte-exact URI membership key, not a replacement identifier.
// The c: and r: prefixes distinguish pinned Change URIs from stable Review URIs.
type RequestURIKey string

// ChangeURIKey selects requests containing the byte-exact original Change URI.
func ChangeURIKey(original string) RequestURIKey { return RequestURIKey("c:" + original) }

// ReviewURIKey selects requests containing any version of the fully scoped review.
func ReviewURIKey(review change.ReviewURI) RequestURIKey { return RequestURIKey("r:" + string(review)) }

// Validate checks the key's domain and the gateway's byte bound without reinterpreting the URI.
func (k RequestURIKey) Validate() error {
	raw := string(k)
	if (!strings.HasPrefix(raw, "c:") && !strings.HasPrefix(raw, "r:")) || len(raw) <= 2 || len(raw) > 257 {
		return fmt.Errorf("URI lookup key requires a c: or r: domain and 1..255 URI bytes")
	}
	return nil
}

// RequestURIKeys returns both key forms, deduplicated in original stack order.
func RequestURIKeys(identities []change.Identity) []RequestURIKey {
	keys := make([]RequestURIKey, 0, 2*len(identities))
	seen := make(map[RequestURIKey]bool)
	for _, parsed := range identities {
		for _, key := range []RequestURIKey{ChangeURIKey(parsed.ChangeURI()), ReviewURIKey(parsed.ReviewURI())} {
			if !seen[key] {
				keys = append(keys, key)
				seen[key] = true
			}
		}
	}
	return keys
}
