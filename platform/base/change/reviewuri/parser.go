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

// Package reviewuri composes pure provider-owned Review URI parsers.
package reviewuri

import (
	"fmt"
	"net/url"

	"github.com/uber/submitqueue/platform/base/change"
	"github.com/uber/submitqueue/platform/base/change/git"
	"github.com/uber/submitqueue/platform/base/change/github"
	"github.com/uber/submitqueue/platform/base/change/phabricator"
)

// Parser dispatches by provider scheme. Its registration map is immutable.
type Parser struct {
	providers map[string]change.ReviewURIParser
}

// New composes parsers supplied by integration wiring. It copies the map.
func New(providers map[string]change.ReviewURIParser) *Parser {
	copied := make(map[string]change.ReviewURIParser, len(providers))
	for scheme, parser := range providers {
		copied[scheme] = parser
	}
	return &Parser{providers: copied}
}

// Builtins returns the standard provider grammar, independent of metadata transports.
// Integrations using other providers pass their own New registry to both writer and reader.
func Builtins() *Parser {
	return New(map[string]change.ReviewURIParser{"github": github.ReviewURIParser{}, "phab": phabricator.ReviewURIParser{}, "git": git.ReviewURIParser{}})
}

func (p *Parser) parserFor(raw string) (change.ReviewURIParser, error) {
	uri, err := url.Parse(raw)
	if err != nil || uri.Scheme == "" {
		return nil, fmt.Errorf("malformed URI")
	}
	parser := p.providers[uri.Scheme]
	if parser == nil {
		return nil, fmt.Errorf("scheme %q: %w", uri.Scheme, change.ErrUnsupportedReviewURI)
	}
	return parser, nil
}

// ParseReviewURI delegates submitted URI derivation to its registered provider.
func (p *Parser) ParseReviewURI(uri string) (change.ReviewURI, error) {
	parser, err := p.parserFor(uri)
	if err != nil {
		return "", err
	}
	return parser.ParseReviewURI(uri)
}

// ValidateReviewURI delegates review grammar validation to its registered provider.
func (p *Parser) ValidateReviewURI(uri change.ReviewURI) error {
	parser, err := p.parserFor(string(uri))
	if err != nil {
		return err
	}
	return parser.ValidateReviewURI(uri)
}
