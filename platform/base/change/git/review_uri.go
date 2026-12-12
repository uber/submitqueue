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

// ReviewURIParser implements the provider's pure review identity grammar.
type ReviewURIParser struct{}

// ParseReviewURI derives the review identity without fetching change metadata.
func (ReviewURIParser) ParseReviewURI(raw string) (change.ReviewURI, error) {
	u, err := url.Parse(raw)
	if err != nil || u.User != nil || strings.Contains(raw, "#") || u.Opaque != "" {
		return "", fmt.Errorf("invalid submitted change URI")
	}
	pinned, _, _ := strings.Cut(raw, "?")
	u.RawQuery, u.ForceQuery = "", false
	if u.String() != pinned {
		return "", fmt.Errorf("noncanonical submitted change URI")
	}
	id, err := ParseChangeID(pinned)
	if err != nil {
		return "", err
	}
	if id.String() != pinned {
		return "", fmt.Errorf("noncanonical submitted change URI")
	}
	// There is no review in a commit-only URI. Preserve the original identity,
	// including its commit and any provider decorations; never group by ref.
	return change.ReviewURI(raw), nil
}

// ValidateReviewURI accepts exactly the submitted commit-only URI grammar.
func (p ReviewURIParser) ValidateReviewURI(uri change.ReviewURI) error {
	parsed, err := p.ParseReviewURI(string(uri))
	if err != nil {
		return err
	}
	if parsed != uri {
		return fmt.Errorf("invalid review URI")
	}
	return nil
}
