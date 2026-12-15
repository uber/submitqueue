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

package git

import "github.com/uber/submitqueue/platform/base/change"

// IdentityParser implements the provider's pure review identity grammar.
type IdentityParser struct{}

// ParseURI validates the exact processing grammar and aliases the commit-only identity.
func (IdentityParser) ParseURI(raw string) (change.Identity, error) {
	if _, err := ParseChangeID(raw); err != nil {
		return change.Identity{}, err
	}
	// A commit-only URI has no movable review; never group commits by ref.
	return change.NewIdentity(raw, change.ReviewURI(raw))
}
