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

package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"unicode/utf8"

	gitid "github.com/uber/submitqueue/platform/base/change/git"
)

const (
	maxChangeInput = 256 << 10
	maxEdits       = 24
	maxChanges     = 12
	maxFileBytes   = 32 << 10
)

var (
	changePattern        = regexp.MustCompile(`^change-[0-9a-f]{24}$`)
	pinPattern           = regexp.MustCompile(`^[0-9a-f]{40}$`)
	pathComponentPattern = regexp.MustCompile(`^[a-zA-Z0-9_][a-zA-Z0-9_.-]*$`)
)

// changeInput describes one pinned commit to create in the sandbox.
type changeInput struct {
	// Base is the initial sandbox pin selector or an existing session change ID.
	Base string `json:"base"`
	// Files contains the complete file replacements in the new commit.
	Files []edit `json:"files"`
}

// edit replaces or creates a single UTF-8 text file.
type edit struct {
	// Path is a slash-separated relative path inside the sandbox checkout.
	Path string `json:"path"`
	// Contents is the complete replacement text.
	Contents string `json:"contents"`
}

// sandboxChange identifies an immutable proposed commit in one lab generation.
type sandboxChange struct {
	// ID is the session-local identifier accepted by land.
	ID string `json:"change_id"`
	// Ref is the sandbox branch retaining the commit.
	Ref string `json:"ref"`
	// Parent is the base commit hash used to create the change.
	Parent string `json:"parent"`
	// Pin is the exact commit hash, even if Ref later moves.
	Pin string `json:"pin"`
	// URI is the pinned change reference accepted by the gateway.
	URI string `json:"change_uri"`
	// Paths lists the edited paths relative to the sandbox checkout.
	Paths []string `json:"paths"`
}

func decodeBoundedJSON(in io.Reader, max int64, value any) error {
	limited := &io.LimitedReader{R: in, N: max + 1}
	d := json.NewDecoder(limited)
	d.DisallowUnknownFields()
	if err := d.Decode(value); err != nil {
		return err
	}
	var extra any
	if err := d.Decode(&extra); !errors.Is(err, io.EOF) {
		return errors.New("expected exactly one JSON value")
	}
	if limited.N == 0 {
		return errors.New("JSON input exceeds the command limit")
	}
	return nil
}

func validEditPath(path string) bool {
	if len(path) > 200 || !filepath.IsLocal(path) || filepath.ToSlash(filepath.Clean(path)) != path {
		return false
	}
	for _, component := range strings.Split(path, "/") {
		if !pathComponentPattern.MatchString(component) {
			return false
		}
	}
	return true
}

func validateEdits(input changeInput) error {
	if input.Base != "sandbox" && !changePattern.MatchString(input.Base) {
		return errors.New("base must be sandbox or an exact session change ID")
	}
	if len(input.Files) == 0 || len(input.Files) > maxEdits {
		return errors.New("invalid number of text edits")
	}
	seen := make(map[string]bool)
	for _, edit := range input.Files {
		if !validEditPath(edit.Path) || seen[edit.Path] {
			return errors.New("invalid or repeated relative edit path")
		}
		seen[edit.Path] = true
		if !utf8.ValidString(edit.Contents) || len(edit.Contents) > maxFileBytes || strings.IndexByte(edit.Contents, 0) >= 0 {
			return errors.New("edit must be bounded UTF-8 text")
		}
	}
	return nil
}

func sandboxRepo(dir string) string { return filepath.Join(dir, "git", "sandbox.git") }

func createSandboxChange(ctx context.Context, dir string, m manifest, input changeInput, lease *os.File) (sandboxChange, error) {
	if err := validateEdits(input); err != nil {
		return sandboxChange{}, err
	}
	base := m.SandboxBase
	if input.Base != "sandbox" {
		parent, err := loadPinnedChange(ctx, dir, input.Base)
		if err != nil {
			return sandboxChange{}, err
		}
		base = parent.Pin
	}
	if !pinPattern.MatchString(base) {
		return sandboxChange{}, errors.New("lab sandbox base is not verifiable")
	}
	id := "change-" + randomHex(12)
	tree, err := os.MkdirTemp(dir, "edit-")
	if err != nil {
		return sandboxChange{}, err
	}
	defer os.RemoveAll(tree)
	if _, err := gitOutputWithLease(ctx, dir, lease, "-c", "protocol.file.allow=always", "clone", "--no-hardlinks", "--no-checkout", "--", sandboxRepo(dir), tree); err != nil {
		return sandboxChange{}, err
	}
	if _, err := gitOutputWithLease(ctx, tree, lease, "-c", "core.hooksPath=/dev/null", "checkout", "--detach", base); err != nil {
		return sandboxChange{}, err
	}
	out := sandboxChange{ID: id, Ref: "refs/heads/lab/" + id, Parent: base, Paths: make([]string, 0, len(input.Files))}
	for _, edit := range input.Files {
		if err := applyEdit(tree, edit); err != nil {
			return sandboxChange{}, err
		}
		out.Paths = append(out.Paths, edit.Path)
	}
	if _, err := gitOutputWithLease(ctx, tree, lease, append([]string{"--literal-pathspecs", "add", "--"}, out.Paths...)...); err != nil {
		return sandboxChange{}, err
	}
	if _, err := gitOutputWithLease(ctx, tree, lease, "-c", "core.hooksPath=/dev/null", "-c", "user.name=Submitqueue UI Lab", "-c", "user.email=lab@example.invalid", "commit", "--no-gpg-sign", "-m", "Lab change "+id); err != nil {
		return sandboxChange{}, err
	}
	pin, err := gitOutputWithLease(ctx, tree, lease, "rev-parse", "--verify", "HEAD^{commit}")
	if err != nil {
		return sandboxChange{}, err
	}
	out.Pin = strings.TrimSpace(string(pin))
	if !pinPattern.MatchString(out.Pin) {
		return sandboxChange{}, errors.New("Git did not produce a full commit pin")
	}
	out.URI = sandboxChangeURI(out.Ref, out.Pin)
	if _, err := gitOutputWithLease(ctx, tree, lease, "-c", "core.hooksPath=/dev/null", "-c", "protocol.file.allow=always", "push", "--no-verify", "--force-with-lease="+out.Ref+":", "--", sandboxRepo(dir), out.Pin+":"+out.Ref); err != nil {
		return sandboxChange{}, err
	}
	if err := writePrivateJSON(dir, "changes", id, out); err != nil {
		return sandboxChange{}, err
	}
	return out, nil
}

func sandboxChangeURI(ref, pin string) string {
	return (gitid.ChangeID{Scheme: "git", Remote: "git.example.com", Repo: "sandbox", Ref: ref, CommitSHA: pin}).String()
}

func applyEdit(tree string, edit edit) error {
	path := tree
	for _, part := range strings.Split(filepath.Dir(edit.Path), string(filepath.Separator)) {
		if part == "." {
			continue
		}
		path = filepath.Join(path, part)
		if err := os.Mkdir(path, 0o755); err != nil && !errors.Is(err, os.ErrExist) {
			return err
		}
		i, err := os.Lstat(path)
		if err != nil {
			return err
		}
		if !i.IsDir() {
			return errors.New("edit parent is not an ordinary directory")
		}
	}
	path = filepath.Join(tree, edit.Path)
	if i, err := os.Lstat(path); err == nil && !i.Mode().IsRegular() {
		return errors.New("edit would replace a symlink or non-regular file")
	} else if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return os.WriteFile(path, []byte(edit.Contents), 0o644)
}

func loadPinnedChange(ctx context.Context, dir, id string) (sandboxChange, error) {
	var change sandboxChange
	if !changePattern.MatchString(id) {
		return change, errors.New("expected a known session change ID")
	}
	f, err := os.Open(filepath.Join(dir, "changes", id+".json"))
	if err != nil {
		return change, fmt.Errorf("change %s is not available in this session: %w", id, err)
	}
	defer f.Close()
	if err := decodeBoundedJSON(f, maxChangeInput, &change); err != nil {
		return change, err
	}
	if change.ID != id || change.Ref != "refs/heads/lab/"+id || !pinPattern.MatchString(change.Pin) || change.URI != sandboxChangeURI(change.Ref, change.Pin) {
		return change, errors.New("session change identity does not match its receipt")
	}
	pin, err := gitOutput(ctx, sandboxRepo(dir), "rev-parse", "--verify", change.Ref+"^{commit}")
	if err != nil {
		return change, err
	}
	if strings.TrimSpace(string(pin)) != change.Pin {
		return change, errors.New("sandbox ref no longer matches the registered pin")
	}
	return change, nil
}

func writePrivateJSON(dir, subdir, id string, value any) error {
	parent := filepath.Join(dir, subdir)
	if err := os.MkdirAll(parent, 0o700); err != nil {
		return err
	}
	f, err := os.CreateTemp(parent, ".record-")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if err := errors.Join(json.NewEncoder(f).Encode(value), f.Sync(), f.Close()); err != nil {
		return err
	}
	return os.Rename(f.Name(), filepath.Join(parent, id+".json"))
}
