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

package git

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/uber/submitqueue/platform/base/change"
)

func TestIdentityParserUsesProcessingGrammar(t *testing.T) {
	original := "git://git.example.com/team/repo/refs%2Fheads%2Fmain/" + strings.Repeat("a", 40)
	for _, suffix := range []string{"", "?", "?hint=x%2Fy", "?sq-fake=build-fail", "#fragment"} {
		t.Run(suffix, func(t *testing.T) {
			raw := original + suffix
			_, processingError := ParseChangeID(raw)
			identity, identityError := (IdentityParser{}).ParseURI(raw)
			if suffix != "" {
				require.Error(t, processingError)
				require.Error(t, identityError)
				require.Empty(t, identity.ReviewURI())
				return
			}
			require.NoError(t, processingError)
			require.NoError(t, identityError)
			require.Equal(t, raw, identity.ChangeURI())
			require.Equal(t, change.ReviewURI(raw), identity.ReviewURI())
		})
	}
}
