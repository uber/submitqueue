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

package changeidentity

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestParsePinned(t *testing.T) {
	sha := strings.Repeat("a", 40)
	for _, tt := range []struct{ name, raw, logical, version string }{
		{"GitHub", "github://github.example.com/Team/Repo/pull/123/" + sha, "github://github.example.com/Team/Repo/pull/123", sha},
		{"Phabricator decorations", "phab://review.example.com:443/D123/456?test=true", "phab://review.example.com:443/D123", "456"},
		{"Git escaped ref", "git://git.example.com/Team/repo/refs%2Fheads%2Ffeature%252Fname/" + sha + "?sq-files=ignored", "git://git.example.com/Team/repo/refs%2Fheads%2Ffeature%252Fname", sha},
		{"Git slash ref distinct", "git://git.example.com/Team/repo/refs%2Fheads%2Ffeature%2Fname/" + sha, "git://git.example.com/Team/repo/refs%2Fheads%2Ffeature%2Fname", sha},
	} {
		t.Run(tt.name, func(t *testing.T) {
			logical, version, err := ParsePinned(tt.raw)
			require.NoError(t, err)
			assert.Equal(t, tt.logical, logical)
			assert.Equal(t, tt.version, version)
			require.NoError(t, ValidateLogical(logical, ""))
			require.NoError(t, ValidateLogical(logical, version))
		})
	}
	for _, raw := range []string{
		"github://github.example.com/team/repo/pull/1/" + sha + "#fragment",
		"github://user:secret@github.example.com/team/repo/pull/1/" + sha,
		"github://GITHUB.example.com/team/repo/pull/1/" + sha,
		"github://github.example.com/team/repo/pull/01/" + sha,
		"phab://review.example.com/D1/02",
		"git://git.example.com/team/repo/refs%2fheads%2fmain/" + sha,
		"unknown://example.com/change/1",
		"github://github.example.com/team/my repo/pull/1/" + sha,
		"git://git.example.com/team/my repo/refs%2Fheads%2Fmain/" + sha,
		"git://git.example.com/team/repo/refs%2Fheads%2Fmain/" + sha + "?remote=other",
	} {
		t.Run(raw, func(t *testing.T) { _, _, err := ParsePinned(raw); require.Error(t, err) })
	}
}

func TestValidateLogical(t *testing.T) {
	for _, tt := range []struct{ logical, version string }{
		{"github://github.example.com/team/repo/pull/1", "short"},
		{"phab://review.example.com/D1", "01"},
		{"phab://review.example.com/D1/2", ""},
		{"github://github.example.com/team/repo/pull/1?ignored=true", ""},
		{"git://git.example.com/team/repo/refs%2Fheads%2Fmain", strings.Repeat("F", 40)},
	} {
		t.Run(tt.logical+tt.version, func(t *testing.T) { require.Error(t, ValidateLogical(tt.logical, tt.version)) })
	}
}
