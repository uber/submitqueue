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

package change

//go:generate mockgen -source=identity.go -destination=mock/uri_parser_mock.go -package=mock

import (
	"fmt"
	"net/url"
	"strings"
)

// ReviewURI is the fully scoped identity of a review, independent of its versions.
// A provider-local Review ID (a PR number or revision) is not a global identity.
// A Change URI pins one patch; a Review URI can acquire versions and does not pin one.
// Commit-only providers deliberately use the byte-exact Change URI as their Review URI.
type ReviewURI string

// Identity is the immutable, locally parsed identity of one original Change URI.
// Its zero value is invalid; NewIdentity and ParseIdentities reject missing data.
type Identity struct {
	// changeURI is the byte-exact pinned original URI.
	changeURI string
	// reviewURI is the fully scoped stable identity, or the exact commit-only URI.
	reviewURI ReviewURI
}

// NewIdentity constructs a mandatory pair after provider-owned local grammar parsing.
// The review must retain the submitted provider scheme and authority.
func NewIdentity(original string, review ReviewURI) (Identity, error) {
	source, err := scopedURI(original)
	if err != nil {
		return Identity{}, fmt.Errorf("invalid Change URI: %w", err)
	}
	target, err := scopedURI(string(review))
	if err != nil {
		return Identity{}, fmt.Errorf("invalid Review URI: %w", err)
	}
	if source.Scheme != target.Scheme || source.Host != target.Host {
		return Identity{}, fmt.Errorf("Review URI must retain Change URI provider and authority")
	}
	return Identity{changeURI: original, reviewURI: review}, nil
}

// ChangeURI returns the byte-exact original pinned Change URI.
func (i Identity) ChangeURI() string { return i.changeURI }

// ReviewURI returns the fully scoped identity guaranteed by successful parsing.
func (i Identity) ReviewURI() ReviewURI { return i.reviewURI }

// URIParser parses original Change URIs using pure provider-owned grammar only.
// Implementations must not perform metadata or network lookups or generic fallbacks.
type URIParser interface {
	ParseURI(original string) (Identity, error)
}

// ParseIdentities validates the complete ordered stack without mutating its input.
// URI-only producers remain supported only when every original has registered grammar.
func ParseIdentities(c Change, parser URIParser) ([]Identity, error) {
	if parser == nil || len(c.URIs) == 0 {
		return nil, fmt.Errorf("Change requires a parser and at least one original URI")
	}
	identities := make([]Identity, 0, len(c.URIs))
	seen := make(map[string]bool, len(c.URIs))
	for _, raw := range c.URIs {
		if seen[raw] {
			return nil, fmt.Errorf("duplicate Change URI %q", raw)
		}
		parsed, err := parser.ParseURI(raw)
		if err != nil {
			return nil, fmt.Errorf("parse Change URI %q: %w", raw, err)
		}
		if parsed.changeURI != raw {
			return nil, fmt.Errorf("parser did not retain original Change URI %q", raw)
		}
		if _, err := NewIdentity(raw, parsed.reviewURI); err != nil {
			return nil, err
		}
		identities = append(identities, parsed)
		seen[raw] = true
	}
	return identities, nil
}

func scopedURI(raw string) (*url.URL, error) {
	u, err := url.Parse(raw)
	if err != nil || u.Scheme == "" || u.Host == "" || u.User != nil || u.Opaque != "" || strings.Contains(raw, "#") {
		return nil, fmt.Errorf("expected an absolute provider URI without credentials or fragment")
	}
	return u, nil
}
