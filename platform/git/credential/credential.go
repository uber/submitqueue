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

// Package credential writes the git config fragment that presents an HTTP(S)
// remote with a token, for a repository to include from its own config.
//
// The token travels as an Authorization header rather than in the remote URL:
// git echoes a remote URL back into its error messages, and from there into
// logs and dead-letter payloads. Keeping it in a file this process owns keeps
// it off the command line too.
//
// Where the fragment lives and how the repository includes it are the
// caller's business; a bare repository and a working tree keep their config in
// different places.
package credential

import (
	"bytes"
	"encoding/base64"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// IsHTTP reports whether remoteURL is reached over HTTP(S), the only kind of
// remote an Authorization header applies to. A local path or an SSH remote
// authenticates by other means. The scheme is matched case-insensitively, as
// git matches it.
func IsHTTP(remoteURL string) bool {
	lower := strings.ToLower(remoteURL)
	return strings.HasPrefix(lower, "http://") || strings.HasPrefix(lower, "https://")
}

// Write stores token, presented as user in HTTP Basic auth, as the
// Authorization header for remoteURL in the fragment at path, and reports
// whether the file changed.
//
// It is cheap enough to call before every command that reaches the remote: a
// fragment already holding the same header is left alone. A changed one is
// written to a temporary file and renamed into place, so a git process reading
// it concurrently sees the old header or the new one, never a partial file.
// The file is readable by its owner only.
func Write(path, remoteURL, user, token string) (bool, error) {
	basic := base64.StdEncoding.EncodeToString([]byte(user + ":" + token))
	fragment := []byte(fmt.Sprintf("[http %q]\n\textraheader = Authorization: Basic %s\n", remoteURL, basic))

	if current, err := os.ReadFile(path); err == nil && bytes.Equal(current, fragment) {
		return false, nil
	}

	// CreateTemp makes the file 0600, so the token is never readable by
	// others, even before the rename.
	tmp, err := os.CreateTemp(filepath.Dir(path), filepath.Base(path)+".*")
	if err != nil {
		return false, fmt.Errorf("write credential %q: %w", path, err)
	}
	defer os.Remove(tmp.Name()) // a no-op once renamed
	if _, err := tmp.Write(fragment); err != nil {
		tmp.Close()
		return false, fmt.Errorf("write credential %q: %w", path, err)
	}
	if err := tmp.Close(); err != nil {
		return false, fmt.Errorf("write credential %q: %w", path, err)
	}
	if err := os.Rename(tmp.Name(), path); err != nil {
		return false, fmt.Errorf("write credential %q: %w", path, err)
	}
	return true, nil
}

// Remove deletes the fragment at path, if there is one, so a repository whose
// remote stops needing a token stops carrying one.
func Remove(path string) error {
	if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("remove stale credential %q: %w", path, err)
	}
	return nil
}
