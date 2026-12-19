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
	"archive/tar"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"syscall"
)

const mysqlImageTarget = "//web/test/e2e:mysql_image_load"
const webImageTarget = "//web/service/submitqueue:image_load"
const sandboxTarget = "//tool/gitsandbox:gitsandbox"

// bazelOutputDir is the Lab-owned directory passed to Bazel as --output_base.
const bazelOutputDir = "bazel-output"

var serverTargets = []struct{ service, label, binary, dockerfile string }{
	{"gateway-service", "//service/submitqueue/gateway/server:gateway", "gateway", "service/submitqueue/gateway/server/Dockerfile"},
	{"orchestrator-service", "//service/submitqueue/orchestrator/server:orchestrator", "orchestrator", "service/submitqueue/orchestrator/server/Dockerfile"},
	{"runway-service", "//service/runway/server:runway", "runway", "service/runway/server/Dockerfile"},
}

type buildArtifacts struct {
	servers map[string]string
	web     string
	mysql   string
	sandbox string
}

type bazelBuild struct {
	source, cache, output string
}

func newBazelBuild(source, sessionDir string) (bazelBuild, error) {
	cache := os.Getenv("SUBMITQUEUE_UI_LAB_BUILD_ROOT")
	if cache == "" {
		dir, err := os.UserCacheDir()
		if err != nil {
			return bazelBuild{}, err
		}
		cache = filepath.Join(dir, "submitqueue-ui-lab")
	}
	cache, err := createExternalDirectory(cache, source)
	if err != nil {
		return bazelBuild{}, err
	}
	return bazelBuild{source: source, cache: cache, output: filepath.Join(sessionDir, bazelOutputDir)}, nil
}

func removeLabBazelOutput(sessionDir string) error {
	if err := privateDirectory(sessionDir); err != nil {
		return err
	}
	root, err := os.OpenRoot(sessionDir)
	if err != nil {
		return err
	}
	defer root.Close()
	info, err := root.Lstat(bazelOutputDir)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if !info.IsDir() {
		return errors.New("lab Bazel output is not a directory")
	}
	// Bazel can leave read-only dependency directories; only those directories need repair.
	err = fs.WalkDir(root.FS(), bazelOutputDir, func(name string, entry fs.DirEntry, err error) error {
		if err != nil || !entry.IsDir() {
			return err
		}
		dir, err := root.OpenFile(name, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_DIRECTORY, 0)
		if err != nil {
			return err
		}
		defer dir.Close()
		info, err := dir.Stat()
		if err != nil {
			return err
		}
		stat, ok := info.Sys().(*syscall.Stat_t)
		if !ok || int(stat.Uid) != os.Geteuid() {
			return errors.New("lab Bazel output contains a directory not owned by this user")
		}
		if info.Mode().Perm()&0o200 == 0 {
			return dir.Chmod(info.Mode() | 0o200)
		}
		return nil
	})
	if err != nil {
		return err
	}
	return root.RemoveAll(bazelOutputDir)
}

func (b bazelBuild) invocation(command string, extra ...string) []string {
	args := []string{"--batch", "--nosystem_rc", "--nohome_rc", "--output_base=" + b.output, command,
		"--lockfile_mode=off", "--experimental_convenience_symlinks=ignore", "--jobs=2",
		"--repository_cache=" + filepath.Join(b.cache, "repository"), "--disk_cache=" + filepath.Join(b.cache, "actions"),
	}
	return append(args, extra...)
}

func bazelEnv() []string {
	return inheritedEnv("PATH", "HOME", "USER", "TMPDIR", "JAVA_HOME", "SSL_CERT_FILE", "SSL_CERT_DIR",
		"HTTPS_PROXY", "HTTP_PROXY", "NO_PROXY", "https_proxy", "http_proxy", "no_proxy", "XDG_CACHE_HOME")
}

func (b bazelBuild) build(ctx context.Context, diagnostic io.Writer) (buildArtifacts, error) {
	labels := []string{webImageTarget, mysqlImageTarget, sandboxTarget}
	for _, server := range serverTargets {
		labels = append(labels, server.label)
	}
	args := b.invocation("build", append([]string{"--output_groups=+tarball", "--color=no", "--curses=no"}, labels...)...)
	cmd := processCommand(ctx, filepath.Join(b.source, "tool", "bazel"), b.source, bazelEnv(), args...)
	cmd.Stderr = diagnostic
	if err := cmd.Run(); err != nil {
		return buildArtifacts{}, fmt.Errorf("build selected checkout (required targets/toolchains): %w", err)
	}
	root, err := b.executionRoot(ctx)
	if err != nil {
		return buildArtifacts{}, err
	}
	out := buildArtifacts{servers: make(map[string]string)}
	for _, server := range serverTargets {
		_, targetName, _ := strings.Cut(server.label, ":")
		path, err := b.findOutput(ctx, root, server.label, "", targetName)
		if err != nil {
			return out, err
		}
		out.servers[server.service] = path
	}
	out.web, err = b.findOutput(ctx, root, webImageTarget, "tarball", ".tar")
	if err != nil {
		return out, err
	}
	out.mysql, err = b.findOutput(ctx, root, mysqlImageTarget, "tarball", ".tar")
	if err != nil {
		return out, err
	}
	out.sandbox, err = b.findOutput(ctx, root, sandboxTarget, "", "gitsandbox")
	return out, err
}

func (b bazelBuild) executionRoot(ctx context.Context) (string, error) {
	data, err := captureCommand(ctx, filepath.Join(b.source, "tool", "bazel"), b.source, bazelEnv(), nil, b.invocation("info", "execution_root")...)
	if err != nil {
		return "", err
	}
	reported := strings.TrimSuffix(string(data), "\n")
	if !filepath.IsAbs(reported) {
		return "", errors.New("Bazel reported a non-absolute execution root")
	}
	root, err := filepath.EvalSymlinks(reported)
	if err != nil {
		return "", err
	}
	base, err := filepath.EvalSymlinks(b.output)
	if err != nil {
		return "", err
	}
	info, err := os.Stat(root)
	if err != nil {
		return "", err
	}
	if !info.IsDir() || root == base || !pathInside(root, base) {
		return "", errors.New("Bazel execution root is outside the lab output base")
	}
	return root, nil
}

func (b bazelBuild) findOutput(ctx context.Context, root, label, group, suffix string) (string, error) {
	flags := []string{"--output=files", label}
	if group != "" {
		flags = append(flags, "--output_groups="+group)
	}
	out, err := captureCommand(ctx, filepath.Join(b.source, "tool", "bazel"), b.source, bazelEnv(), nil, b.invocation("cquery", flags...)...)
	if err != nil {
		return "", err
	}
	var found []string
	for _, l := range strings.Fields(string(out)) {
		if !filepath.IsLocal(l) || !strings.HasPrefix(l, "bazel-out/") {
			continue
		}
		if filepath.Base(l) == suffix || (suffix == ".tar" && strings.HasSuffix(l, suffix)) {
			found = append(found, filepath.Join(root, l))
		}
	}
	if len(found) != 1 {
		return "", fmt.Errorf("expected one %s artifact for %s, got %d", suffix, label, len(found))
	}
	info, err := os.Stat(found[0])
	if err != nil {
		return "", err
	}
	if !info.Mode().IsRegular() {
		return "", errors.New("declared Bazel artifact is not a regular file")
	}
	resolved, err := filepath.EvalSymlinks(found[0])
	if err != nil {
		return "", err
	}
	if !pathInside(resolved, root) {
		return "", errors.New("declared Bazel artifact resolves outside the execution root")
	}
	return resolved, nil
}

func stageFile(source, destination string) error {
	f, err := os.Open(source)
	if err != nil {
		return err
	}
	defer f.Close()
	if err := os.MkdirAll(filepath.Dir(destination), 0o755); err != nil {
		return err
	}
	out, err := os.OpenFile(destination, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return err
	}
	_, err = io.Copy(out, f)
	return errors.Join(err, out.Close())
}

func readDockerArchiveManifest(in io.Reader, tag string) ([]byte, error) {
	var archiveManifest []byte
	r := tar.NewReader(in)
	for {
		h, err := r.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, err
		}
		if h.Name != "manifest.json" {
			continue
		}
		if archiveManifest != nil || h.Size > 1<<20 {
			return nil, errors.New("invalid Docker archive manifest")
		}
		archiveManifest, err = io.ReadAll(r)
		if err != nil {
			return nil, err
		}
	}
	var image []struct {
		Config   string
		Layers   []string
		RepoTags []string
	}
	if err := json.Unmarshal(archiveManifest, &image); err != nil {
		return nil, err
	}
	if len(image) != 1 || image[0].Config == "" || len(image[0].Layers) == 0 {
		return nil, errors.New("expected one Docker image in selected web artifact")
	}
	image[0].RepoTags = []string{tag}
	return json.Marshal(image)
}

func dockerArchiveConfigID(in io.Reader, metadata []byte) (string, error) {
	var image []struct{ Config string }
	if err := json.Unmarshal(metadata, &image); err != nil {
		return "", err
	}
	if len(image) != 1 {
		return "", errors.New("invalid Docker image metadata")
	}
	r := tar.NewReader(in)
	for {
		h, err := r.Next()
		if err != nil {
			return "", fmt.Errorf("find Docker image config: %w", err)
		}
		if h.Name != image[0].Config {
			continue
		}
		if h.Size > 1<<20 {
			return "", errors.New("unexpected Docker image config size")
		}
		hash := sha256.New()
		if _, err := io.Copy(hash, r); err != nil {
			return "", err
		}
		return fmt.Sprintf("sha256:%x", hash.Sum(nil)), nil
	}
}

func writeTaggedDockerArchive(in io.Reader, out io.Writer, manifest []byte) error {
	r, w := tar.NewReader(in), tar.NewWriter(out)
	for {
		h, err := r.Next()
		if errors.Is(err, io.EOF) {
			return w.Close()
		}
		if err != nil {
			return err
		}
		var source io.Reader = r
		switch h.Name {
		case "repositories", "index.json", "oci-layout":
			continue // Docker must not import another tag from alternate archive metadata.
		case "manifest.json":
			h.Size = int64(len(manifest))
			source = bytes.NewReader(manifest)
		}
		if err := w.WriteHeader(h); err != nil {
			return err
		}
		if _, err := io.Copy(w, source); err != nil {
			return err
		}
	}
}

func hashArtifact(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	return fmt.Sprintf("sha256:%x", h.Sum(nil)), nil
}

func stageArtifact(from, to string, mode os.FileMode) (string, error) {
	before, err := hashArtifact(from)
	if err != nil {
		return "", err
	}
	if err := stageFile(from, to); err != nil {
		return "", err
	}
	if err := os.Chmod(to, mode); err != nil {
		return "", err
	}
	after, err := hashArtifact(to)
	if err != nil {
		return "", err
	}
	if after != before {
		return "", errors.New("staged build artifact failed digest verification")
	}
	return after, nil
}
