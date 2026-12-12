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

package github

import (
	"fmt"
	"net/url"
	"strconv"
	"strings"

	"github.com/uber/submitqueue/platform/base/change"
	"github.com/uber/submitqueue/platform/base/change/changeutil"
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
	return change.ReviewURI(fmt.Sprintf("github://%s/%s/%s/pull/%d", id.Host, id.Org, id.Repo, id.PRNumber)), nil
}

// ValidateReviewURI checks the provider's unversioned review grammar.
func (ReviewURIParser) ValidateReviewURI(uri change.ReviewURI) error {
	raw := string(uri)
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != scheme || u.Host == "" || u.User != nil || u.Opaque != "" ||
		u.RawQuery != "" || u.ForceQuery || strings.Contains(raw, "#") || u.String() != raw || !changeutil.IsLowercaseASCII(u.Hostname()) {
		return fmt.Errorf("invalid review URI")
	}
	segments := strings.Split(strings.TrimPrefix(u.EscapedPath(), "/"), "/")
	if len(segments) < 4 || segments[len(segments)-2] != pullSegment {
		return fmt.Errorf("invalid review URI")
	}
	for _, segment := range segments {
		if segment == "" {
			return fmt.Errorf("invalid review URI")
		}
	}
	number := segments[len(segments)-1]
	reviewID, err := strconv.Atoi(number)
	if err != nil || reviewID < 1 || strconv.Itoa(reviewID) != number {
		return fmt.Errorf("invalid review ID")
	}
	return nil
}
