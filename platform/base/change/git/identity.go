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

import (
	"fmt"
	"net/url"
	"strings"

	"github.com/uber/submitqueue/platform/base/change"
)

// IdentityParser implements the provider's pure review identity grammar.
type IdentityParser struct{}

// ParseURI preserves the original and derives mandatory review identity without metadata.
func (IdentityParser) ParseURI(raw string) (change.Identity, error) {
	u, err := url.Parse(raw)
	if err != nil || u.User != nil || strings.Contains(raw, "#") || u.Opaque != "" {
		return change.Identity{}, fmt.Errorf("invalid submitted change URI")
	}
	pinned, _, _ := strings.Cut(raw, "?")
	u.RawQuery, u.ForceQuery = "", false
	if u.String() != pinned {
		return change.Identity{}, fmt.Errorf("noncanonical submitted change URI")
	}
	id, err := ParseChangeID(pinned)
	if err != nil {
		return change.Identity{}, err
	}
	if id.String() != pinned {
		return change.Identity{}, fmt.Errorf("noncanonical submitted change URI")
	}
	// There is no review in a commit-only URI. Preserve the original identity,
	// including its commit and any provider decorations; never group by ref.
	return change.NewIdentity(raw, change.ReviewURI(raw))
}
