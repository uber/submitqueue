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
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/bazelbuild/rules_go/go/runfiles"

	gitexec "github.com/uber/submitqueue/platform/git/exec"
)

func canonicalWorktree(path string) (string, error) {
	absolute, err := filepath.Abs(path)
	if err != nil {
		return "", err
	}
	return filepath.EvalSymlinks(absolute)
}

func resolveLabWorktree(ctx context.Context, path string) (string, error) {
	if !filepath.IsAbs(path) {
		return "", errors.New("--path must be absolute")
	}
	start, err := canonicalWorktree(path)
	if err != nil {
		return "", err
	}
	top, err := gitOutput(ctx, start, "rev-parse", "--show-toplevel")
	if err != nil {
		return "", fmt.Errorf("--path must name a directory inside an existing Git worktree: %w", err)
	}
	root, err := canonicalWorktree(strings.TrimSuffix(string(top), "\n"))
	if err != nil {
		return "", err
	}
	return root, verifyLabCheckout(root)
}

func verifyLabCheckout(root string) error {
	for _, name := range []string{".bazelversion", "MODULE.bazel", "tool/bazel", "service/submitqueue/docker-compose.yml"} {
		if _, err := regularSourceFile(root, name); err != nil {
			return fmt.Errorf("not a compatible SubmitQueue checkout: %w", err)
		}
	}
	return nil
}

func pinnedGit() (string, error) {
	path, err := runfiles.Rlocation("_main/tool/submitqueue-ui-lab/git_runtime/git")
	if err != nil {
		return "", fmt.Errorf("locate pinned Git in the lab CLI's Bazel runfiles: %w", err)
	}
	return path, nil
}

func gitOutput(ctx context.Context, dir string, args ...string) ([]byte, error) {
	return gitOutputWithLease(ctx, dir, nil, args...)
}

func gitOutputWithLease(ctx context.Context, dir string, lease *os.File, args ...string) ([]byte, error) {
	git, err := pinnedGit()
	if err != nil {
		return nil, err
	}
	env := gitexec.Env(gitexec.EnvOptions{Literal: []string{"PATH=" + filepath.Dir(git), "GIT_EXEC_PATH=" + filepath.Dir(git), "GIT_OPTIONAL_LOCKS=0"}})
	return captureLeasedCommand(ctx, git, dir, env, nil, lease, append([]string{"-c", "core.fsmonitor=false"}, args...)...)
}

func snapshotSource(ctx context.Context, root string, includeDirty bool) (sourceIdentity, error) {
	m := sourceIdentity{Worktree: root}
	top, err := gitOutput(ctx, root, "rev-parse", "--show-toplevel")
	if err != nil || strings.TrimSpace(string(top)) != root {
		return m, errors.New("--worktree must name an existing Git worktree root")
	}
	if err := verifyLabCheckout(root); err != nil {
		return m, err
	}
	head, err := gitOutput(ctx, root, "rev-parse", "--verify", "HEAD^{commit}")
	if err != nil {
		return m, err
	}
	m.Head = strings.TrimSpace(string(head))
	branch, err := gitOutput(ctx, root, "rev-parse", "--abbrev-ref", "HEAD")
	if err != nil {
		return m, err
	}
	if b := strings.TrimSpace(string(branch)); b != "HEAD" {
		m.Branch = b
	}
	status, err := gitOutput(ctx, root, "status", "--porcelain=v1", "-z", "--untracked-files=all")
	if err != nil {
		return m, err
	}
	m.Dirty = len(status) != 0
	if m.Dirty && !includeDirty {
		return m, errors.New("worktree has staged, unstaged, or untracked changes; opt in with --include-dirty")
	}
	h := sha256.New()
	_, _ = io.WriteString(h, m.Head)
	if m.Dirty {
		index, err := gitOutput(ctx, root, "ls-files", "--stage", "-z")
		if err != nil {
			return m, err
		}
		files, err := sourceFileInventory(ctx, root, true)
		if err != nil {
			return m, err
		}
		_, _ = h.Write(status)
		_, _ = h.Write(index)
		for _, name := range files {
			if err := ctx.Err(); err != nil {
				return m, err
			}
			if err := fingerprintSourceFile(h, root, name); err != nil {
				return m, err
			}
		}
	}
	m.Fingerprint = hex.EncodeToString(h.Sum(nil))
	return m, nil
}

func sourceFileInventory(ctx context.Context, root string, includeUntracked bool, paths ...string) ([]string, error) {
	args := []string{"ls-files", "--cached", "--deduplicate", "-z"}
	if includeUntracked {
		args = append(args, "--others", "--exclude-standard")
	}
	data, err := gitOutput(ctx, root, append(append(args, "--"), paths...)...)
	if err != nil {
		return nil, err
	}
	var files []string
	for name := range bytes.SplitSeq(data, []byte{0}) {
		if len(name) != 0 {
			files = append(files, string(name))
		}
	}
	slices.Sort(files)
	return files, nil
}

func fingerprintSourceFile(w io.Writer, root, name string) error {
	if !filepath.IsLocal(name) {
		return errors.New("invalid path in checkout inventory")
	}
	path := filepath.Join(root, name)
	_, _ = fmt.Fprintf(w, "\x00%d:%s\x00", len(name), name)
	if parent, err := filepath.EvalSymlinks(filepath.Dir(path)); err == nil && parent != filepath.Dir(path) {
		return errors.New("checkout inventory contains a symlinked parent directory")
	}
	info, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	_, _ = fmt.Fprintf(w, "%d\x00%d\x00", info.Mode(), info.Size())
	switch {
	case info.Mode().IsRegular():
		f, err := os.Open(path)
		if err != nil {
			return err
		}
		defer f.Close()
		n, err := io.Copy(w, io.LimitReader(f, info.Size()+1))
		if err == nil && n != info.Size() {
			return errors.New("checkout file changed while fingerprinting")
		}
		return err
	case info.Mode()&os.ModeSymlink != 0:
		link, err := os.Readlink(path)
		if err == nil {
			_, _ = io.WriteString(w, link)
		}
		return err
	default:
		return fmt.Errorf("checkout input is not a regular file or symlink: %s", name)
	}
}

func regularSourceFile(root, name string) (string, error) {
	path := filepath.Join(root, name)
	resolved, err := filepath.EvalSymlinks(path)
	if err != nil {
		return "", err
	}
	info, err := os.Stat(path)
	if err != nil {
		return "", err
	}
	if path != resolved || !info.Mode().IsRegular() {
		return "", fmt.Errorf("not a regular source file: %s", name)
	}
	return path, nil
}
