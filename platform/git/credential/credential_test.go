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

package credential

import (
	"encoding/base64"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const remote = "https://github.com/o/r.git"

func TestIsHTTP(t *testing.T) {
	for url, want := range map[string]bool{
		"https://github.com/o/r.git":  true,
		"http://git.example.com/r":    true,
		"HTTPS://github.com/o/r.git":  true,
		"ssh://git@github.com/o/r":    false,
		"git@github.com:o/r.git":      false,
		"file:///srv/git/sandbox.git": false,
		"/srv/git/sandbox.git":        false,
	} {
		assert.Equal(t, want, IsHTTP(url), url)
	}
}

func TestWrite_StoresTheHeader(t *testing.T) {
	path := filepath.Join(t.TempDir(), "credentials.config")

	changed, err := Write(path, remote, "x-access-token", "s3cret")
	require.NoError(t, err)
	assert.True(t, changed)

	content, err := os.ReadFile(path)
	require.NoError(t, err)
	basic := base64.StdEncoding.EncodeToString([]byte("x-access-token:s3cret"))
	assert.Equal(t, "[http \"https://github.com/o/r.git\"]\n\textraheader = Authorization: Basic "+basic+"\n", string(content))
	assert.NotContains(t, string(content), "s3cret", "the token is base64-encoded, never literal")

	info, err := os.Stat(path)
	require.NoError(t, err)
	assert.Equal(t, os.FileMode(0o600), info.Mode().Perm(), "credential must not be readable by others")
}

func TestWrite_SkipsAnUnchangedHeaderAndReplacesAChangedOne(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "credentials.config")

	_, err := Write(path, remote, "x-access-token", "first")
	require.NoError(t, err)
	before, err := os.Stat(path)
	require.NoError(t, err)

	changed, err := Write(path, remote, "x-access-token", "first")
	require.NoError(t, err)
	assert.False(t, changed)
	after, err := os.Stat(path)
	require.NoError(t, err)
	assert.True(t, os.SameFile(before, after), "an unchanged header is not rewritten")

	changed, err = Write(path, remote, "x-access-token", "second")
	require.NoError(t, err)
	assert.True(t, changed)
	content, err := os.ReadFile(path)
	require.NoError(t, err)
	assert.Contains(t, string(content), base64.StdEncoding.EncodeToString([]byte("x-access-token:second")))

	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	assert.Len(t, entries, 1, "no temporary file is left behind")
}

func TestWrite_FailsWhenTheDirectoryIsMissing(t *testing.T) {
	_, err := Write(filepath.Join(t.TempDir(), "missing", "credentials.config"), remote, "u", "t")
	assert.Error(t, err)
}

func TestRemove(t *testing.T) {
	path := filepath.Join(t.TempDir(), "credentials.config")
	require.NoError(t, Remove(path), "removing a fragment that is not there is not an error")

	_, err := Write(path, remote, "u", "t")
	require.NoError(t, err)
	require.NoError(t, Remove(path))
	assert.NoFileExists(t, path)
}
