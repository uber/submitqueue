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

// Package changeidentity derives provider-scoped logical identities without changing pinned input URIs.
package changeidentity

import (
	"fmt"
	"net/url"
	"strings"

	gitchange "github.com/uber/submitqueue/platform/base/change/git"
	githubchange "github.com/uber/submitqueue/platform/base/change/github"
	phabchange "github.com/uber/submitqueue/platform/base/change/phabricator"
)

// ParsePinned returns a canonical logical URI and version for a supported pinned URI.
// Recognized non-identity query decorations are excluded; credentials, fragments and noncanonical paths are rejected.
func ParsePinned(raw string) (logicalURI, version string, err error) {
	u, err := url.Parse(raw)
	if err != nil || u.User != nil || strings.Contains(raw, "#") || u.Opaque != "" {
		return "", "", fmt.Errorf("invalid pinned change URI")
	}
	if u.Scheme == "git" && u.RawQuery != "" {
		query, parseErr := url.ParseQuery(u.RawQuery)
		if parseErr != nil {
			return "", "", fmt.Errorf("invalid change query decorations")
		}
		for key := range query {
			if key != "sq-files" && key != "sq-fake" {
				return "", "", fmt.Errorf("unsupported Git change query decoration")
			}
		}
	}
	u.RawQuery, u.ForceQuery = "", false
	pinned, _, _ := strings.Cut(raw, "?")
	if u.String() != pinned {
		return "", "", fmt.Errorf("noncanonical pinned change URI")
	}
	var canonical string
	switch u.Scheme {
	case "github":
		id, parseErr := githubchange.ParseChangeID(pinned)
		if parseErr != nil {
			return "", "", parseErr
		}
		canonical = id.String()
	case "phab":
		id, parseErr := phabchange.ParseChangeID(pinned)
		if parseErr != nil {
			return "", "", parseErr
		}
		canonical = id.String()
	case "git":
		id, parseErr := gitchange.ParseChangeID(pinned)
		if parseErr != nil {
			return "", "", parseErr
		}
		canonical = id.String()
	default:
		return "", "", fmt.Errorf("unsupported change scheme %q", u.Scheme)
	}
	if canonical != pinned {
		return "", "", fmt.Errorf("noncanonical pinned change URI")
	}
	split := strings.LastIndexByte(canonical, '/')
	return canonical[:split], canonical[split+1:], nil
}

// ValidateLogical accepts an unpinned canonical provider URI and an optional canonical version.
func ValidateLogical(logicalURI, version string) error {
	testVersion := version
	if testVersion == "" {
		testVersion = strings.Repeat("a", 40)
		if strings.HasPrefix(logicalURI, "phab://") {
			testVersion = "1"
		}
	}
	logical, parsedVersion, err := ParsePinned(logicalURI + "/" + testVersion)
	if err != nil || logical != logicalURI || parsedVersion != testVersion {
		return fmt.Errorf("invalid logical change URI or version")
	}
	return nil
}
