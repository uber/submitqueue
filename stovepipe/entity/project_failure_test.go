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

package entity

import (
	"math"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestNewProjectFailure(t *testing.T) {
	fact := ValidationFact{Project: "service", URI: "git://repo/commit", RequestID: "10", Degree: 1, CreatedAt: 1000}
	entry, err := NewProjectFailure(fact)
	require.NoError(t, err)
	require.Equal(t, ProjectFailure{Project: fact.Project, RequestID: fact.RequestID, URI: fact.URI, ObservedAtMs: fact.CreatedAt}, entry)
	for _, mutate := range []func(*ValidationFact){
		func(f *ValidationFact) { f.Project = "" }, func(f *ValidationFact) { f.URI = "" },
		func(f *ValidationFact) { f.RequestID = "01" }, func(f *ValidationFact) { f.CreatedAt = 0 },
		func(f *ValidationFact) { f.Degree = math.NaN() }, func(f *ValidationFact) { f.Degree = 0 }, func(f *ValidationFact) { f.Degree = 2 },
	} {
		invalid := fact
		mutate(&invalid)
		_, err := NewProjectFailure(invalid)
		require.Error(t, err)
	}
}
