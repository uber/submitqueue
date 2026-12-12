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

import "errors"

// ReviewURI is the provider-scoped identity of a review, independent of its submitted versions.
// A commit-only provider uses the original submitted Change URI as its Review URI.
// It is not a review number: a Review ID is scoped by its provider instance and repository.
type ReviewURI string

// ErrUnsupportedReviewURI means no parser is registered for a URI's provider.
var ErrUnsupportedReviewURI = errors.New("unsupported review URI provider")

// ReviewURIParser derives and validates identities locally, without metadata or network calls.
// Providers own their URI grammar. Integrators inject the same parser into readers and writers.
// Malformed input for a registered provider returns an error other than ErrUnsupportedReviewURI.
type ReviewURIParser interface {
	// ParseReviewURI derives a Review URI from an immutable submitted Change URI.
	ParseReviewURI(changeURI string) (ReviewURI, error)
	// ValidateReviewURI checks a Review URI without inventing a submitted version.
	ValidateReviewURI(reviewURI ReviewURI) error
}
