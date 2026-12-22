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

// Package identity composes mandatory local provider identity grammars.
package identity

import (
	"fmt"
	"net/url"
	"reflect"
	"strings"

	"github.com/uber/submitqueue/platform/base/change"
	"github.com/uber/submitqueue/platform/base/change/git"
	"github.com/uber/submitqueue/platform/base/change/github"
	"github.com/uber/submitqueue/platform/base/change/phabricator"
)

// Parser is an immutable registry of provider-owned local URI grammars.
type Parser struct {
	providers map[string]change.URIParser
}

// New copies and validates the registry; no process-global registrations are used.
func New(providers map[string]change.URIParser) (*Parser, error) {
	if len(providers) == 0 {
		return nil, fmt.Errorf("at least one provider grammar is required")
	}
	copied := make(map[string]change.URIParser, len(providers))
	for scheme, grammar := range providers {
		u, err := url.Parse(scheme + "://provider.example/")
		if err != nil || u.Scheme != scheme || strings.ToLower(scheme) != scheme || isNilParser(grammar) {
			return nil, fmt.Errorf("invalid provider grammar registration %q", scheme)
		}
		copied[scheme] = grammar
	}
	return &Parser{providers: copied}, nil
}

// Builtins returns GitHub, Phabricator and commit-only Git grammar without transports.
func Builtins() *Parser {
	p, _ := New(map[string]change.URIParser{"github": github.IdentityParser{}, "phab": phabricator.IdentityParser{}, "git": git.IdentityParser{}})
	return p
}

// ParseURI guarantees a mandatory identity or returns an error, including for unknown providers.
func (p *Parser) ParseURI(raw string) (change.Identity, error) {
	u, err := url.Parse(raw)
	if err != nil || u.Scheme == "" {
		return change.Identity{}, fmt.Errorf("malformed Change URI")
	}
	if p == nil {
		return change.Identity{}, fmt.Errorf("missing provider grammar registry")
	}
	grammar := p.providers[u.Scheme]
	if grammar == nil {
		return change.Identity{}, fmt.Errorf("unregistered Change URI provider %q", u.Scheme)
	}
	parsed, err := grammar.ParseURI(raw)
	if err != nil {
		return change.Identity{}, err
	}
	if parsed.ChangeURI() != raw {
		return change.Identity{}, fmt.Errorf("provider parser changed the original URI")
	}
	return change.NewIdentity(raw, parsed.ReviewURI())
}

func isNilParser(grammar change.URIParser) bool {
	if grammar == nil {
		return true
	}
	value := reflect.ValueOf(grammar)
	switch value.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return value.IsNil()
	default:
		return false
	}
}
