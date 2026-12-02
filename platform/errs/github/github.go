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

// Package github classifies GitHub-specific throttling before generic HTTP statuses.
package github

import (
	"github.com/uber/submitqueue/platform/errs"
	"github.com/uber/submitqueue/platform/githubapi"
)

// Classifier recognizes rate limits, including GraphQL HTTP 200 and HTTP 403.
// Register it before the HTTP classifier; ordinary permission failures stay permanent.
var Classifier errs.Classifier = classifier{}

type classifier struct{}

func (classifier) Classify(err error) errs.Verdict {
	if _, ok := err.(*githubapi.RateLimitError); ok {
		return errs.InfraDependencyRetryable
	}
	return errs.Unknown
}
