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

package reviewuri

import (
	"errors"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/uber/submitqueue/platform/base/change"
)

func TestBuiltinReviewURIs(t *testing.T) {
	shaA, shaB := strings.Repeat("a", 40), strings.Repeat("b", 40)
	parser := Builtins()
	for _, tc := range []struct {
		submitted string
		review    change.ReviewURI
	}{
		{"github://github.example.com/Team/Repo/pull/123/" + shaA, "github://github.example.com/Team/Repo/pull/123"},
		{"github://github.example.com/Team/Repo/pull/123/" + shaB + "?test=true", "github://github.example.com/Team/Repo/pull/123"},
		{"phab://review.example.com:443/D123/456?test=true", "phab://review.example.com:443/D123"},
		{"git://git.example.com/Team/repo/refs%2Fheads%2Ffeature%252Fname/" + shaA, change.ReviewURI("git://git.example.com/Team/repo/refs%2Fheads%2Ffeature%252Fname/" + shaA)},
		{"git://git.example.com/Team/repo/refs%2Fheads%2Ffeature%252Fname/" + shaB + "?sq-files=x", change.ReviewURI("git://git.example.com/Team/repo/refs%2Fheads%2Ffeature%252Fname/" + shaB + "?sq-files=x")},
	} {
		t.Run(tc.submitted, func(t *testing.T) {
			got, err := parser.ParseReviewURI(tc.submitted)
			require.NoError(t, err)
			require.Equal(t, tc.review, got)
			require.NoError(t, parser.ValidateReviewURI(got))
		})
	}
	a, err := parser.ParseReviewURI("git://git.example.com/team/repo/refs%2Fheads%2Fmain/" + shaA)
	require.NoError(t, err)
	b, err := parser.ParseReviewURI("git://git.example.com/team/repo/refs%2Fheads%2Fmain/" + shaB)
	require.NoError(t, err)
	require.NotEqual(t, a, b, "different commits on one ref are different reviews")
	for _, raw := range []string{
		"github://user:secret@github.example.com/team/repo/pull/1/" + shaA,
		"github://github.example.com/team/my repo/pull/1/" + shaA,
		"github://GITHUB.example.com/team/repo/pull/1/" + shaA,
		"github://github.example.com/team/repo/pull/01/" + shaA,
		"phab://review.example.com/D1/02", "phab://review.example.com/D1/2#fragment",
		"git://git.example.com/team/repo/refs%2fheads%2fmain/" + shaA,
	} {
		_, err := parser.ParseReviewURI(raw)
		require.Error(t, err)
		require.False(t, errors.Is(err, change.ErrUnsupportedReviewURI))
	}
	_, err = parser.ParseReviewURI("custom://provider/1")
	require.ErrorIs(t, err, change.ErrUnsupportedReviewURI)
	require.Error(t, parser.ValidateReviewURI("git://git.example.com/team/repo/refs%2Fheads%2Fmain"))
	require.Error(t, parser.ValidateReviewURI("github://github.example.com/team/repo/pull/1?x=y"))
}

// houseParser models an integrator's different URI grammar; it has no client or IO.
type houseParser struct{}

func (houseParser) ParseReviewURI(raw string) (change.ReviewURI, error) {
	review, version, ok := strings.Cut(raw, "@")
	if !ok || version == "" || !strings.HasPrefix(review, "house://reviews/") {
		return "", errors.New("malformed house change URI")
	}
	return change.ReviewURI(review), nil
}
func (houseParser) ValidateReviewURI(uri change.ReviewURI) error {
	if !strings.HasPrefix(string(uri), "house://reviews/") || strings.Contains(string(uri), "@") {
		return errors.New("malformed house review URI")
	}
	return nil
}

func TestIntegratorSuppliedGrammar(t *testing.T) {
	providers := map[string]change.ReviewURIParser{"house": houseParser{}}
	parser := New(providers)
	delete(providers, "house")
	got, err := parser.ParseReviewURI("house://reviews/R7@v2")
	require.NoError(t, err)
	require.Equal(t, change.ReviewURI("house://reviews/R7"), got)
	require.NoError(t, parser.ValidateReviewURI(got))
	_, err = parser.ParseReviewURI("house://reviews/R7")
	require.Error(t, err)
	require.NotErrorIs(t, err, change.ErrUnsupportedReviewURI)
	_, err = parser.ParseReviewURI("other://reviews/R7@v2")
	require.ErrorIs(t, err, change.ErrUnsupportedReviewURI)
}
