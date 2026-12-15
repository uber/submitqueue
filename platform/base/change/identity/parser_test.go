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

package identity

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/uber/submitqueue/platform/base/change"
	changemock "github.com/uber/submitqueue/platform/base/change/mock"
	"go.uber.org/mock/gomock"
)

func TestMandatoryIdentityFromOriginal(t *testing.T) {
	sha := strings.Repeat("a", 40)
	for _, tt := range []struct{ name, original, review string }{
		{"github", "github://github.example.com/team/repo/pull/12/" + sha, "github://github.example.com/team/repo/pull/12"},
		{"other repo", "github://github.example.com/team/other/pull/12/" + sha, "github://github.example.com/team/other/pull/12"},
		{"other host", "github://other.example.com:8443/team/repo/pull/12/" + sha, "github://other.example.com:8443/team/repo/pull/12"},
		{"query decorations", "github://github.example.com/team/repo/pull/12/" + sha + "?provider_hint=x%2Fy", "github://github.example.com/team/repo/pull/12"},
		{"phabricator", "phab://review.example.com:443/D12/789", "phab://review.example.com:443/D12"},
		{"git byte exact", "git://git.example.com/team/repo/refs%2Fheads%2Fmain/" + sha, "git://git.example.com/team/repo/refs%2Fheads%2Fmain/" + sha},
	} {
		t.Run(tt.name, func(t *testing.T) {
			parsed, err := Builtins().ParseURI(tt.original)
			require.NoError(t, err)
			require.Equal(t, tt.original, parsed.ChangeURI())
			require.Equal(t, change.ReviewURI(tt.review), parsed.ReviewURI())
		})
	}
}

func TestUnknownAndMalformedDoNotBecomeCommitOnly(t *testing.T) {
	for _, raw := range []string{"", "12", "custom://review.example.com/12/patch", "git://git.example.com/repo/ref/not-a-sha", "git://git.example.com/repo/refs%2Fheads%2Fmain/" + strings.Repeat("a", 40) + "?hint=x%2Fy", "github://github.example.com/o/r/pull/12", "phab://review.example.com/D12/0", "phab://user@review.example.com/D12/1", "phab://review.example.com/D12/1#fragment"} {
		t.Run(raw, func(t *testing.T) {
			parsed, err := Builtins().ParseURI(raw)
			require.Error(t, err)
			require.Empty(t, parsed.ReviewURI())
		})
	}
}

func TestCustomGrammarRegistrationAndRegistryIsolation(t *testing.T) {
	original := "custom://review.example.com/repository/reviews/12/versions/7"
	review := change.ReviewURI("custom://review.example.com/repository/reviews/12")
	derived, err := change.NewIdentity(original, review)
	require.NoError(t, err)
	grammar := changemock.NewMockURIParser(gomock.NewController(t))
	grammar.EXPECT().ParseURI(original).Return(derived, nil)
	providers := map[string]change.URIParser{"custom": grammar}
	parser, err := New(providers)
	require.NoError(t, err)
	providers["custom"] = nil
	parsed, err := change.ParseIdentities(change.Change{URIs: []string{original}}, parser)
	require.NoError(t, err)
	require.Equal(t, review, parsed[0].ReviewURI())
	for _, providers := range []map[string]change.URIParser{nil, {"": grammar}, {"Custom": grammar}, {"custom": nil}, {"custom": (*Parser)(nil)}} {
		_, err := New(providers)
		require.Error(t, err)
	}
	invalid := changemock.NewMockURIParser(gomock.NewController(t))
	invalid.EXPECT().ParseURI(original).Return(change.Identity{}, nil)
	bad, err := New(map[string]change.URIParser{"custom": invalid})
	require.NoError(t, err)
	_, err = bad.ParseURI(original)
	require.Error(t, err)
}

func TestUntrustedEnvelopeBoundaryRejectsMissingIdentity(t *testing.T) {
	original := "phab://review.example.com/D12/7"
	for _, c := range []change.Change{{}, {URIs: []string{original, original}}, {URIs: []string{"unknown://review.example.com/a"}}} {
		_, err := change.ParseIdentities(c, Builtins())
		require.Error(t, err)
	}
	broken := changemock.NewMockURIParser(gomock.NewController(t))
	broken.EXPECT().ParseURI(original).Return(change.Identity{}, nil)
	_, err := change.ParseIdentities(change.Change{URIs: []string{original}}, broken)
	require.Error(t, err)
	_, err = change.ParseIdentities(change.Change{URIs: []string{original}}, nil)
	require.Error(t, err)
	_, err = change.NewIdentity(original, "")
	require.Error(t, err)
	_, err = change.NewIdentity(original, "phab://different.example.com/D12")
	require.Error(t, err)
	input := change.Change{URIs: []string{original}}
	parsed, err := change.ParseIdentities(input, Builtins())
	require.NoError(t, err)
	input.URIs[0] = "mutated"
	require.Equal(t, original, parsed[0].ChangeURI())
}
