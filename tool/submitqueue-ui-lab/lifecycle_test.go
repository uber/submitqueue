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
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestResolveWorktreeUsesPinnedGitWithoutLabState(t *testing.T) {
	t.Setenv("PATH", t.TempDir())
	t.Setenv("XDG_STATE_HOME", "invalid-relative-state")
	t.Setenv("DOCKER_HOST", "tcp://untrusted.invalid:2375")
	ctx := context.Background()
	checkout, err := canonicalWorktree(t.TempDir())
	require.NoError(t, err)
	_, err = gitOutput(ctx, checkout, "init", "-b", "main")
	require.NoError(t, err)
	for _, name := range []string{".bazelversion", "MODULE.bazel", "tool/bazel", "service/submitqueue/docker-compose.yml"} {
		path := filepath.Join(checkout, name)
		require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o700))
		require.NoError(t, os.WriteFile(path, nil, 0o600))
	}
	var output, diagnostic bytes.Buffer
	require.Zero(t, runCLI(ctx, []string{"resolve-worktree", "--path", filepath.Join(checkout, "service", "submitqueue"), "--json"}, &output, &diagnostic))
	assert.Empty(t, diagnostic.String())
	var result struct {
		Data struct{ Worktree string } `json:"data"`
	}
	require.NoError(t, json.Unmarshal(output.Bytes(), &result))
	assert.Equal(t, checkout, result.Data.Worktree)
	foreign := t.TempDir()
	_, err = gitOutput(ctx, foreign, "init", "-b", "main")
	require.NoError(t, err)
	for _, path := range []string{"relative", filepath.Join(checkout, "missing"), foreign} {
		t.Run(path, func(t *testing.T) {
			output.Reset()
			diagnostic.Reset()
			assert.NotZero(t, runCLI(ctx, []string{"resolve-worktree", "--path", path, "--json"}, &output, &diagnostic))
			assert.NotEmpty(t, diagnostic.String())
		})
	}
}

func TestCheckoutSnapshotProtectsDirtyInputs(t *testing.T) {
	git, err := pinnedGit()
	require.NoError(t, err)
	t.Setenv("PATH", t.TempDir())
	ctx := context.Background()
	repo := t.TempDir()
	gitRun := func(args ...string) {
		t.Helper()
		cmd := exec.CommandContext(ctx, git, args...)
		cmd.Dir = repo
		cmd.Env = append(inheritedEnv("PATH"), "GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL="+os.DevNull)
		output, err := cmd.CombinedOutput()
		require.NoError(t, err, "%s", output)
	}
	gitRun("init", "-b", "main")
	write := func(path, content string) {
		t.Helper()
		absolute := filepath.Join(repo, path)
		require.NoError(t, os.MkdirAll(filepath.Dir(absolute), 0o755))
		require.NoError(t, os.WriteFile(absolute, []byte(content), 0o644))
	}
	for _, name := range []string{".bazelversion", "MODULE.bazel", "tool/bazel", "service/submitqueue/docker-compose.yml"} {
		write(name, "checked-in input")
	}
	const counterSchema = "platform/extension/counter/mysql/schema/"
	for _, schema := range []string{counterSchema, "submitqueue/gateway/extension/storage/mysql/schema/", "submitqueue/orchestrator/extension/storage/mysql/schema/", "platform/extension/messagequeue/mysql/schema/"} {
		write(schema+"base.sql", "-- tracked test input")
	}
	write(counterSchema+"deleted.sql", "-- included only while present")
	write(".gitignore", "ignored\nignored.sql\n")
	gitRun("add", ".")
	gitRun("-c", "user.name=Lab Test", "-c", "user.email=lab@example.invalid", "commit", "-m", "test")
	clean, err := snapshotSource(ctx, repo, false)
	require.NoError(t, err)
	assert.False(t, clean.Dirty)
	assert.Equal(t, "main", clean.Branch)

	write("ignored", "never included")
	write(counterSchema+"ignored.sql", "-- never staged")
	require.NoError(t, verifySourceSnapshot(ctx, clean, false))
	cleanDir := filepath.Join(t.TempDir(), "lab")
	require.NoError(t, os.Mkdir(cleanDir, 0o700))
	require.NoError(t, stageLabSchemas(ctx, clean, cleanDir))
	assert.FileExists(t, filepath.Join(cleanDir, "schema/mysql-app/00-base.sql"))
	assert.FileExists(t, filepath.Join(cleanDir, "schema/mysql-app/00-deleted.sql"))
	assert.NoFileExists(t, filepath.Join(cleanDir, "schema/mysql-app/00-ignored.sql"))
	write("tracked", "stage this")
	gitRun("add", "tracked")
	write("tracked", "then edit the worktree")
	write("untracked", "optional input")
	write(counterSchema+"opt-in.sql", "-- opted-in dirty SQL")
	require.NoError(t, os.Remove(filepath.Join(repo, counterSchema, "deleted.sql")))
	_, err = snapshotSource(ctx, repo, false)
	require.Error(t, err)
	dirty, err := snapshotSource(ctx, repo, true)
	require.NoError(t, err)
	assert.True(t, dirty.Dirty)
	assert.Equal(t, clean.Head, dirty.Head)
	require.NoError(t, verifySourceSnapshot(ctx, dirty, true))
	dirtyDir := filepath.Join(t.TempDir(), "lab")
	require.NoError(t, os.Mkdir(dirtyDir, 0o700))
	require.NoError(t, stageLabSchemas(ctx, dirty, dirtyDir))
	assert.FileExists(t, filepath.Join(dirtyDir, "schema/mysql-app/00-base.sql"))
	assert.FileExists(t, filepath.Join(dirtyDir, "schema/mysql-app/00-opt-in.sql"))
	assert.NoFileExists(t, filepath.Join(dirtyDir, "schema/mysql-app/00-deleted.sql"))
	assert.NoFileExists(t, filepath.Join(dirtyDir, "schema/mysql-app/00-ignored.sql"))
	write(counterSchema+"opt-in.sql", "-- content changed without changing porcelain status")
	require.Error(t, verifySourceSnapshot(ctx, dirty, true))

	gitRun("checkout", "--detach", "HEAD")
	detached, err := snapshotSource(ctx, repo, true)
	require.NoError(t, err)
	assert.Empty(t, detached.Branch)
}

func TestMySQLInitPermissionsUnderRestrictiveUmask(t *testing.T) {
	if os.Getenv("SQ_LAB_MYSQL_MODE_FIXTURE_CHILD") != "1" {
		child := exec.Command(os.Args[0], "-test.run=^TestMySQLInitPermissionsUnderRestrictiveUmask$")
		child.Env = append(os.Environ(), "SQ_LAB_MYSQL_MODE_FIXTURE_CHILD=1")
		output, err := child.CombinedOutput()
		require.NoError(t, err, "%s", output)
		return
	}
	syscall.Umask(0o077)
	ctx := context.Background()
	source := t.TempDir()
	_, err := gitOutput(ctx, source, "init", "-b", "main")
	require.NoError(t, err)
	for _, schema := range []string{"platform/extension/counter/mysql/schema", "submitqueue/gateway/extension/storage/mysql/schema", "submitqueue/orchestrator/extension/storage/mysql/schema", "platform/extension/messagequeue/mysql/schema"} {
		dir := filepath.Join(source, schema)
		require.NoError(t, os.MkdirAll(dir, 0o755))
		require.NoError(t, os.WriteFile(filepath.Join(dir, "base.sql"), []byte("-- MySQL initialization fixture\n"), 0o644))
	}
	_, err = gitOutput(ctx, source, "add", ".")
	require.NoError(t, err)

	generation := filepath.Join(t.TempDir(), "lab")
	require.NoError(t, os.Mkdir(generation, 0o700))
	for _, name := range []string{"password", "compose.json", "neighbor"} {
		require.NoError(t, os.WriteFile(filepath.Join(generation, name), []byte("private fixture"), 0o600))
	}
	snapshot := sourceIdentity{Worktree: source}
	require.NoError(t, stageLabSchemas(ctx, snapshot, generation))
	for name, expected := range map[string]os.FileMode{
		".": 0o700, "schema": 0o700,
		"schema/mysql-app": 0o755, "schema/mysql-queue": 0o755,
		"schema/mysql-app/00-base.sql": 0o644, "schema/mysql-app/01-base.sql": 0o644,
		"schema/mysql-app/02-base.sql": 0o644, "schema/mysql-queue/00-base.sql": 0o644,
		"password": 0o600, "compose.json": 0o600, "neighbor": 0o600,
	} {
		entry, err := os.Lstat(filepath.Join(generation, name))
		require.NoError(t, err)
		assert.Equal(t, expected, entry.Mode().Perm(), "%s", name)
		if filepath.Ext(name) == ".sql" {
			assert.True(t, entry.Mode().IsRegular())
			data, err := os.ReadFile(filepath.Join(generation, name))
			require.NoError(t, err)
			assert.Equal(t, "-- MySQL initialization fixture\n", string(data))
		}
	}
	unowned := filepath.Join(t.TempDir(), "not-private")
	require.NoError(t, os.Mkdir(unowned, 0o700))
	require.NoError(t, os.Chmod(unowned, 0o755))
	require.Error(t, stageLabSchemas(ctx, snapshot, unowned))
	assert.NoDirExists(t, filepath.Join(unowned, "schema"))

	aliased := filepath.Join(t.TempDir(), "aliased-lab")
	require.NoError(t, os.Mkdir(aliased, 0o700))
	require.NoError(t, os.Symlink(unowned, filepath.Join(aliased, "schema")))
	require.Error(t, stageLabSchemas(ctx, snapshot, aliased))
	assert.NoDirExists(t, filepath.Join(unowned, "mysql-app"))
}

func TestLabStorageNeverCreatesFilesUnderSource(t *testing.T) {
	source, outside := t.TempDir(), t.TempDir()
	link := filepath.Join(outside, "linked-source")
	require.NoError(t, os.Symlink(source, link))
	for _, root := range []string{source, link} {
		t.Run(root, func(t *testing.T) {
			_, err := createExternalDirectory(filepath.Join(root, "not-created"), source)
			require.Error(t, err)
			assert.NoDirExists(t, filepath.Join(source, "not-created"))
		})
	}
}

func TestRemoveLabBazelOutputWithReadOnlyDirectories(t *testing.T) {
	state := t.TempDir()
	session := filepath.Join(state, "session")
	require.NoError(t, os.Mkdir(session, 0o700))
	outside := filepath.Join(state, "shared-cache")
	require.NoError(t, os.Mkdir(outside, 0o700))
	sentinel := filepath.Join(outside, "keep")
	require.NoError(t, os.WriteFile(sentinel, []byte("untouched"), 0o400))
	require.NoError(t, os.Chmod(outside, 0o500))
	t.Cleanup(func() { _ = os.Chmod(outside, 0o700) })
	output := filepath.Join(session, bazelOutputDir)
	nested := filepath.Join(output, "deps", "package")
	require.NoError(t, os.MkdirAll(nested, 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(nested, "generated.d.ts"), nil, 0o400))
	require.NoError(t, os.Symlink(outside, filepath.Join(nested, "external")))
	require.NoError(t, os.Chmod(nested, 0o500))
	require.NoError(t, os.Chmod(filepath.Dir(nested), 0o500))
	require.NoError(t, os.Chmod(output, 0o500))
	require.NoError(t, removeLabBazelOutput(session))
	assert.NoDirExists(t, output)
	got, err := os.ReadFile(sentinel)
	require.NoError(t, err)
	assert.Equal(t, "untouched", string(got))
	info, err := os.Stat(outside)
	require.NoError(t, err)
	assert.Equal(t, os.FileMode(0o500), info.Mode().Perm())
	require.NoError(t, removeLabBazelOutput(session))
	require.NoError(t, os.Symlink(outside, output))
	require.Error(t, removeLabBazelOutput(session))
	assert.FileExists(t, sentinel)
}

func TestOwnerMustMatchBothProcessAndLease(t *testing.T) {
	top := t.TempDir()
	dir := filepath.Join(top, "lab-0123456789abcdef01234567")
	require.NoError(t, os.Mkdir(dir, 0o700))
	owner, err := identifyProcess(os.Getpid())
	require.NoError(t, err)
	m := manifest{Version: protocolVersion, Owner: owner, labView: labView{ID: filepath.Base(dir), Generation: "generation", State: stateStarting}}
	require.NoError(t, writeManifest(dir, m))
	f, err := lockSession(context.Background(), dir, "owner.lock")
	require.NoError(t, err)
	live, err := ownerIsLive(dir, m)
	require.NoError(t, err)
	assert.True(t, live)
	otherGeneration := m
	otherGeneration.Owner.StartTicks += "0"
	_, err = ownerIsLive(dir, otherGeneration)
	require.Error(t, err)
	require.Error(t, cleanupStaleLab(context.Background(), dir, m))
	require.NoError(t, f.Close())
	_, err = ownerIsLive(dir, m)
	require.Error(t, err, "process identity without its lease cannot authorize actions or cleanup")
	require.Error(t, cleanupStaleLab(context.Background(), dir, otherGeneration))
	require.NoError(t, writeManifest(dir, otherGeneration))
	require.NoError(t, cleanupStaleLab(context.Background(), dir, otherGeneration))
	fresh, err := readManifest(dir)
	require.NoError(t, err)
	assert.Equal(t, stateStopped, fresh.State)
	require.NoError(t, cleanupStaleLab(context.Background(), dir, fresh))
}

func TestLabPasswordSelection(t *testing.T) {
	first, err := readLabPassword(context.Background(), false)
	require.NoError(t, err)
	second, err := readLabPassword(context.Background(), false)
	require.NoError(t, err)
	assert.Regexp(t, `^[0-9a-f]{64}$`, first)
	assert.NotEqual(t, first, second)
	for _, tt := range []struct {
		name, input string
		ok          bool
	}{
		{"literal password", "  chosen café: pass!  ", true},
		{"byte limit", strings.Repeat("a", 256), true},
		{"empty", "", false},
		{"blank", "  ", false},
		{"too long", strings.Repeat("é", 129), false},
		{"invalid UTF-8", string([]byte{0xff}), false},
		{"terminal escape", "chosen\x1b[2J", false},
		{"terminal newline", "chosen\nvalue", false},
		{"terminal direction control", "chosen\u202evalue", false},
		{"Compose interpolation", "chosen$VALUE", false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got, err := validateLabPassword([]byte(tt.input))
			if !tt.ok {
				require.Error(t, err)
				assert.Empty(t, got)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.input, got)
		})
	}
}

func TestStartupReadyDoesNotIncludeBrowserCredentials(t *testing.T) {
	view := manifest{labView: labView{ID: "lab-0123456789abcdef01234567", State: stateReady, BrowserURL: "http://127.0.0.1:31000"}}
	for _, machine := range []bool{false, true} {
		var output bytes.Buffer
		require.NoError(t, writeLabReady(&output, view, machine, "ssh -N -L 127.0.0.1:31000:127.0.0.1:31000 lab"))
		if machine {
			assert.Contains(t, output.String(), `"ssh_forward":"ssh -N -L 127.0.0.1:31000:127.0.0.1:31000 lab"`)
		}
		assert.Contains(t, output.String(), view.BrowserURL)
		assert.NotContains(t, output.String(), "Password")
	}
	var diagnostics bytes.Buffer
	printLabTerminalDetails(&diagnostics, true, "fixture-browser-password", "ssh-safe-hint")
	assert.Empty(t, diagnostics.String())
}

func TestSSHBrowserForwardUsesVerifiedLocalBrowserBinding(t *testing.T) {
	const browser = "http://127.0.0.1:31000"
	const conn = "192.0.2.12 50432 198.51.100.10 22"
	for _, tt := range []struct{ name, connection, url, host, account, want string }{
		{"not SSH", "", browser, "lab.example", "dev", ""},
		{"ordinary SSH", conn, browser, "lab.example", "dev", "ssh -N -L 127.0.0.1:31000:127.0.0.1:31000 dev@lab.example"},
		{"custom SSH port", "2001:db8::20 50000 2001:db8::10 2222", browser, "lab", "dev", "ssh -N -L 127.0.0.1:31000:127.0.0.1:31000 -p 2222 dev@lab"},
		{"unusable account omitted", conn, browser, "lab", "dev;bad", "ssh -N -L 127.0.0.1:31000:127.0.0.1:31000 lab"},
		{"bad endpoint", "host 50000 198.51.100.10 22", browser, "lab", "dev", ""},
		{"bad SSH port", "192.0.2.12 50000 198.51.100.10 0", browser, "lab", "dev", ""},
		{"shell syntax", conn, browser, "lab;touch", "dev", ""},
		{"flag host", conn, browser, "-lab", "dev", ""},
		{"wildcard URL", conn, "http://0.0.0.0:31000", "lab", "dev", ""},
		{"browser path", conn, browser + "/queue/demo-queue", "lab", "dev", ""},
	} {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, sshBrowserForward(tt.connection, tt.url, tt.host, tt.account))
		})
	}
}

func TestUIReadyRequiresAuthenticationAndObservedEmptyGatewayList(t *testing.T) {
	for _, tt := range []struct {
		name, payload             string
		enforceAuth, render, want bool
	}{
		{"empty authenticated queue", `{"requests":[],"nextHref":null}`, true, true, true},
		{"not an empty queue", `{"requests":[{"sqid":"demo-queue/1"}]}`, true, true, false},
		{"missing gateway result", `{}`, true, true, false},
		{"more gateway rows", `{"requests":[],"nextHref":"/next"}`, true, true, false},
		{"public requests endpoint", `{"requests":[]}`, false, true, false},
		{"missing queue deep link", `{"requests":[]}`, true, false, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if user, pass, ok := r.BasicAuth(); tt.enforceAuth && (!ok || user != "test" || pass != "local-test-token") {
					w.Header().Set("WWW-Authenticate", `Basic realm="test"`)
					w.WriteHeader(http.StatusUnauthorized)
					return
				}
				switch r.URL.Path {
				case "/api/queue/demo-queue/requests":
					w.Header().Set("Content-Type", "application/json")
					_, _ = io.WriteString(w, tt.payload)
				case "/queue/demo-queue":
					if !tt.render {
						w.WriteHeader(http.StatusNotFound)
						return
					}
					w.Header().Set("Content-Type", "text/html")
					_, _ = io.WriteString(w, "<html><title>Demo queue</title></html>")
				default:
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			defer srv.Close()
			err := checkEmptyUI(context.Background(), srv.Client(), srv.URL, "local-test-token")
			if tt.want {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
			}
		})
	}
}

func TestComposeDropsOriginalPortPublicationAndExternalEdges(t *testing.T) {
	selected := composeFile{Services: map[string]composeService{}}
	for _, service := range labServices {
		selected.Services[service] = composeService{
			Image: "mysql:8.0", Health: json.RawMessage(`{"test":["CMD","true"]}`),
			Env:      map[string]string{"UNAUTHORIZED_URL": "https://external.invalid"},
			Ports:    []composePort{{Target: 3306, Published: "3306", HostIP: "0.0.0.0"}},
			Networks: map[string]json.RawMessage{"external": nil},
		}
	}
	m := manifest{labView: labView{ID: "lab-0123456789abcdef01234567", Generation: "generation"}}
	dir := t.TempDir()
	plan, err := labCompose(selected, dir, m, "token", true)
	require.NoError(t, err)
	for _, service := range []string{"mysql-app", "mysql-queue"} {
		assert.Contains(t, plan.Services[service].Mounts, bindMount(dir, "schema/"+service, "/docker-entrypoint-initdb.d", true))
	}
	for _, service := range labServices {
		assert.NotContains(t, plan.Services[service].Env, "UNAUTHORIZED_URL")
		assert.NotContains(t, plan.Services[service].Networks, "external")
		if service != webService {
			assert.Empty(t, plan.Services[service].Ports)
		}
	}
	for _, tc := range []struct {
		name, service string
		change        func(*composeService)
	}{
		{"exposed gateway", "gateway-service", func(s *composeService) { s.Ports = []composePort{{Target: 8080}} }},
		{"IPv4-only override", webService, func(s *composeService) {
			s.Ports = []composePort{{Target: 3000, Published: "0", HostIP: "0.0.0.0", Protocol: "tcp"}}
		}},
		{"fixed web bind", webService, func(s *composeService) {
			s.Ports = []composePort{{Target: 3000, Published: "3000", HostIP: "127.0.0.1", Protocol: "tcp"}}
		}},
		{"processing egress", "runway-service", func(s *composeService) {
			s.Networks = map[string]json.RawMessage{privateNetwork: nil, edgeNetwork: nil}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			original := plan.Services[tc.service]
			s := original
			tc.change(&s)
			plan.Services[tc.service] = s
			require.Error(t, verifyComposeIsolation(plan, m.Generation))
			plan.Services[tc.service] = original
		})
	}
}

func TestSelectLabQueuePreservesDefaultsAndSandboxStanza(t *testing.T) {
	for _, tc := range []struct{ name, input, want string }{
		{"profiles", `defaults: {buildRunner: {type: fake}}
queues:
  - name: demo-queue
    changeProvider: {type: git, git: {remoteUrl: "file:///srv/git/sandbox.git", target: main}}
    analyzer: {type: pathoverlap, by: directory}
  - name: e2e-git-queue
    analyzer: {type: none}
`, `defaults: {buildRunner: {type: fake}}
queues:
  - name: demo-queue
    changeProvider: {type: git, git: {remoteUrl: "file:///srv/git/sandbox.git", target: main}}
    analyzer: {type: pathoverlap, by: directory}
`},
		{"mergers", `defaults: {merger: {type: noop}}
queues:
  - name: e2e-git-queue
    merger: {type: git, defaultStrategy: REBASE}
  - name: demo-queue
    merger: {type: git, target: main, defaultStrategy: SQUASH_REBASE, checkStaleness: true}
`, `defaults: {merger: {type: noop}}
queues:
  - name: demo-queue
    merger: {type: git, target: main, defaultStrategy: SQUASH_REBASE, checkStaleness: true}
`},
		{"missing", "queues: [{name: e2e-git-queue}]", ""},
		{"duplicate", "queues: [{name: demo-queue}, {name: demo-queue}]", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := selectLabQueue([]byte(tc.input))
			if tc.want == "" {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			assert.YAMLEq(t, tc.want, string(got))
		})
	}
}

func TestIPv6BrowserProbeRequiresAnApplicableLocalFamily(t *testing.T) {
	for _, tc := range []struct {
		name        string
		ips         []net.Addr
		probe, fail bool
	}{
		{"IPv4 only", []net.Addr{&net.IPAddr{IP: net.ParseIP("127.0.0.1")}}, false, false},
		{"IPv6 available", []net.Addr{&net.IPNet{IP: net.IPv6loopback, Mask: net.CIDRMask(128, 128)}}, true, false},
		{"IPv6 interface without loopback", []net.Addr{&net.IPAddr{IP: net.ParseIP("2001:db8::1")}}, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			probe, err := ipv6BrowserProbeRequired(tc.ips)
			if tc.fail {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.probe, probe)
		})
	}
}

func TestWildcardBrowserURLs(t *testing.T) {
	for _, tc := range []struct {
		name     string
		bindings []dockerPort
		want     []string
	}{
		{"IPv4 host", []dockerPort{{"0.0.0.0", "54321"}}, []string{"http://127.0.0.1:54321"}},
		{"dual stack host", []dockerPort{{"::", "54321"}, {"0.0.0.0", "54321"}}, []string{"http://127.0.0.1:54321", "http://[::1]:54321"}},
		{"loopback only", []dockerPort{{"127.0.0.1", "54321"}}, nil},
		{"extra bind", []dockerPort{{"::", "54321"}, {"0.0.0.0", "54321"}, {"0.0.0.0", "54322"}}, nil},
		{"different ports", []dockerPort{{"::", "54320"}, {"0.0.0.0", "54321"}}, nil},
		{"unassigned", []dockerPort{{"0.0.0.0", "0"}}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := wildcardBrowserURLs(tc.bindings)
			if tc.want == nil {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.want, got)
		})
	}
}

func TestVerifiedLabPortsRejectUnintendedMappings(t *testing.T) {
	m := manifest{labView: labView{ID: "lab-0123456789abcdef01234567"}}
	privateName, edgeName := m.ID+"_"+privateNetwork, m.ID+"_"+edgeNetwork
	for _, tc := range []struct {
		name   string
		mutate func(web, backend *dockerContainer)
	}{
		{"valid", nil},
		{"backend host bind", func(_, backend *dockerContainer) {
			backend.HostConfig.PortBindings = map[string][]dockerPort{"8080/tcp": {{"0.0.0.0", "8080"}}}
		}},
		{"backend live mapping", func(_, backend *dockerContainer) {
			backend.NetworkSettings.Ports = map[string][]dockerPort{"8080/tcp": {{"0.0.0.0", "8080"}}}
		}},
		{"automatic publish", func(_, backend *dockerContainer) { backend.HostConfig.PublishAllPorts = true }},
		{"extra web port", func(web, _ *dockerContainer) {
			web.NetworkSettings.Ports["3000/udp"] = []dockerPort{{"0.0.0.0", "54321"}}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var r ownedResources
			for _, service := range labServices {
				var c dockerContainer
				c.State.Running = true
				c.Config.Labels = map[string]string{serviceLabel: service}
				c.NetworkSettings.Networks = map[string]json.RawMessage{privateName: nil}
				if service == webService {
					c.NetworkSettings.Networks[edgeName] = nil
					c.HostConfig.PortBindings = map[string][]dockerPort{"3000/tcp": {{"", "0"}}}
					c.NetworkSettings.Ports = map[string][]dockerPort{"3000/tcp": {{"0.0.0.0", "54321"}}}
				}
				r.containers = append(r.containers, c)
			}
			if tc.mutate != nil {
				tc.mutate(&r.containers[len(r.containers)-1], &r.containers[0])
				_, err := verifyLabContainerPorts(r, m, true)
				require.Error(t, err)
				return
			}
			urls, err := verifyLabContainerPorts(r, m, true)
			require.NoError(t, err)
			assert.Equal(t, []string{"http://127.0.0.1:54321"}, urls)
		})
	}
}

func TestDockerTCPSelectionRequiresExplicitLoopbackTLS(t *testing.T) {
	for _, tc := range []struct {
		endpoint string
		allowed  bool
	}{
		{"tcp://localhost:2376", true}, {"tcp://127.0.0.1:2376", true}, {"tcp://[::1]:2376", true},
		{"tcp://0.0.0.0:2376", false}, {"tcp://example.invalid:2376", false}, {"tcp://localhost.example:2376", false},
		{"tcp://user@localhost:2376", false}, {"tcp://localhost:2376/", false}, {"tcp://localhost:0", false},
		{"tcp://localhost", false}, {"tcp://127.0.0.1:2376?tls=0", false},
	} {
		t.Run(tc.endpoint, func(t *testing.T) {
			err := verifyLoopbackDockerEndpoint(context.Background(), tc.endpoint)
			if tc.allowed {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
			}
		})
	}
	require.Error(t, verifyDockerTLSFiles("relative"))
	require.Error(t, verifyDockerTLSFiles(t.TempDir()))
}

func TestWebArchiveDoesNotLoadASharedTag(t *testing.T) {
	var src bytes.Buffer
	w := tar.NewWriter(&src)
	for _, entry := range []struct{ name, content string }{
		{"manifest.json", `[{"Config":"config.json","Layers":["layer.tar"],"RepoTags":["shared:latest"]}]`},
		{"repositories", `{"shared":{"latest":"external"}}`}, {"config.json", "{}"}, {"layer.tar", "image layer"},
	} {
		require.NoError(t, w.WriteHeader(&tar.Header{Name: entry.name, Mode: 0o644, Size: int64(len(entry.content))}))
		_, err := io.WriteString(w, entry.content)
		require.NoError(t, err)
	}
	require.NoError(t, w.Close())
	metadata, err := readDockerArchiveManifest(bytes.NewReader(src.Bytes()), "private:latest")
	require.NoError(t, err)
	var tagged bytes.Buffer
	require.NoError(t, writeTaggedDockerArchive(bytes.NewReader(src.Bytes()), &tagged, metadata))
	r := tar.NewReader(&tagged)
	entries := map[string]string{}
	for {
		h, err := r.Next()
		if err == io.EOF {
			break
		}
		require.NoError(t, err)
		b, err := io.ReadAll(r)
		require.NoError(t, err)
		entries[h.Name] = string(b)
	}
	assert.NotContains(t, entries, "repositories")
	assert.NotContains(t, entries["manifest.json"], "shared:latest")
	assert.Contains(t, entries["manifest.json"], "private:latest")
	assert.Equal(t, "image layer", entries["layer.tar"])
}

func TestReadyProtocolKeepsPrivateOwnerAndDaemonOutOfStdout(t *testing.T) {
	view := publicView(manifest{labView: labView{ID: "lab-0123456789abcdef01234567", State: stateUnavailable, BrowserURL: "stale-url"},
		Owner: processIdentity{PID: 4321, BootID: "private-boot", StartTicks: "1"}, Docker: dockerIdentity{Socket: "private-socket", ID: "private-id"}})
	var out bytes.Buffer
	require.NoError(t, showLab(&out, true, view))
	assert.Equal(t, 1, strings.Count(out.String(), "\n"))
	assert.NotContains(t, out.String(), "private-")
	assert.NotContains(t, out.String(), "stale-url")
}

func TestDockerSocketRejectsNonDaemonPeersWithoutContactingDockerAPI(t *testing.T) {
	dir, err := os.MkdirTemp("", "lab-peer-")
	require.NoError(t, err)
	defer os.RemoveAll(dir)
	socket := filepath.Join(dir, "docker.sock")
	listener, err := net.Listen("unix", socket)
	require.NoError(t, err)
	defer listener.Close()
	t.Setenv("DOCKER_CONTEXT", "")
	t.Setenv("DOCKER_HOST", "unix://"+socket)
	_, _, err = localDockerSocket(context.Background(), "not-executed")
	require.Error(t, err)
	t.Setenv("DOCKER_HOST", "tcp://127.0.0.1:1")
	_, _, err = localDockerSocket(context.Background(), "not-executed")
	require.Error(t, err)
}

func TestInterruptedDaemonOperationIsNotReportedStopped(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "lab-0123456789abcdef01234567")
	require.NoError(t, os.Mkdir(dir, 0o700))
	m := manifest{Version: protocolVersion, DaemonMutationPending: true, Assets: true, labView: labView{
		ID: filepath.Base(dir), Generation: "generation", State: stateStarting,
	}}
	require.Error(t, settleLabOnExit(context.Background(), dir, m, nil))
	fresh, err := readManifest(dir)
	require.NoError(t, err)
	assert.Equal(t, stateUnavailable, fresh.State)
	assert.True(t, fresh.Assets)
	assert.True(t, fresh.DaemonMutationPending)
	assert.False(t, publicView(fresh).Actionable)
}

func TestDirectDockerRequiresVerifiableEngine(t *testing.T) {
	for _, tt := range []struct {
		version string
		major   int
	}{
		{"27.5.1", 0}, {"28.5.2", 28}, {"29.0.0", 29}, {"29.1.0+distribution", 29}, {"invalid", 0},
	} {
		t.Run(tt.version, func(t *testing.T) {
			got, err := directDockerMajor(tt.version)
			if tt.major == 0 {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.major, got)
		})
	}
}

func TestComposeConfigUsesPinnedExecutableWithoutDockerPlugin(t *testing.T) {
	t.Setenv("PATH", t.TempDir())
	t.Setenv("DOCKER_CONFIG", t.TempDir())
	t.Setenv("DOCKER_CONTEXT", "untrusted-context")
	t.Setenv("DOCKER_HOST", "tcp://untrusted.invalid:2375")
	cfg := t.TempDir()
	client := dockerClient{executable: filepath.Join(cfg, "not-a-docker-cli"), configDir: cfg, identity: dockerIdentity{Socket: filepath.Join(cfg, "daemon.sock")}}
	plan := `{"services":{"web":{"image":"example.invalid/web:latest"}}}`
	require.NoError(t, os.WriteFile(filepath.Join(cfg, "compose.json"), []byte(plan), 0o600))
	out, err := client.compose(context.Background(), cfg, "lab-probe", "config", "--format", "json")
	require.NoError(t, err)
	var config composeFile
	require.NoError(t, json.Unmarshal(out, &config))
	assert.Equal(t, "example.invalid/web:latest", config.Services["web"].Image)
}

func TestRemoveLabResourcesChecksOwnedMySQLImageIdentity(t *testing.T) {
	for _, matches := range []bool{true, false} {
		t.Run(fmt.Sprintf("recorded image matches: %t", matches), func(t *testing.T) {
			dir := t.TempDir()
			id := "lab-0123456789abcdef01234567"
			tag := labImage(id, mysqlImage)
			removed := filepath.Join(dir, "removed")
			recorded := "sha256:" + strings.Repeat("a", 64)
			actual := recorded
			if !matches {
				actual = "sha256:" + strings.Repeat("b", 64)
			}
			script := fmt.Sprintf(`#!/bin/sh
shift 4
case "$1 $2" in
  'container ls'|'network ls'|'volume ls') ;;
  'image ls')
    if [ "$6" = %q ]; then printf '%%s\n' %q; fi ;;
  'image rm') printf '%%s\n' "$4" >> %q ;;
  *) exit 2 ;;
esac
`, "reference="+tag, actual, removed)
			exe := filepath.Join(dir, "docker")
			require.NoError(t, os.WriteFile(exe, []byte(script), 0o700))
			d := dockerClient{configDir: dir, executable: exe, identity: dockerIdentity{ID: "local", Socket: filepath.Join(dir, "docker.sock")}}
			m := manifest{Docker: d.identity, labView: labView{ID: id, Generation: "generation"}, Images: map[string]string{mysqlImage: recorded}}
			err := d.removeLabResources(context.Background(), m)
			if !matches {
				require.Error(t, err)
				assert.NoFileExists(t, removed)
				return
			}
			require.NoError(t, err)
			data, err := os.ReadFile(removed)
			require.NoError(t, err)
			assert.Equal(t, tag+"\n", string(data))
		})
	}
}

func TestComposeWaitCapabilities(t *testing.T) {
	assert.True(t, supportsComposeWait([]byte("  --wait    Wait until healthy\n  --wait-timeout int  Maximum duration")))
	assert.False(t, supportsComposeWait([]byte("  --wait-placeholder    Example\n  --wait-timeout int  Maximum duration")))
	assert.False(t, supportsComposeWait([]byte("  --wait    Wait until healthy")))
}

func TestDaemonRoutingRequiresExplicitSafePolicy(t *testing.T) {
	for _, tt := range []struct {
		name, version string
		flags         []string
		want          bool
	}{
		{"explicit safe Docker 28 routing", "28.5.2", []string{"--allow-direct-routing=false", "--iptables=true"}, true},
		{"depends on current config file", "28.5.2", nil, false},
		{"direct routing", "28.5.2", []string{"--allow-direct-routing=true", "--iptables=true"}, false},
		{"disabled firewall", "28.5.2", []string{"--allow-direct-routing=false", "--iptables=false"}, false},
		{"conflicting firewall options", "28.5.2", []string{"--allow-direct-routing=false", "--iptables=false", "--iptables=true"}, false},
		{"unverified backend", "29.0.0", []string{"--allow-direct-routing=false", "--iptables=true"}, false},
		{"explicit Docker 29 backend", "29.0.0", []string{"--allow-direct-routing=false", "--iptables=true", "--firewall-backend=iptables"}, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			major, err := directDockerMajor(tt.version)
			require.NoError(t, err)
			assert.Equal(t, tt.want, safeDockerRoutingFlags(append([]string{"/usr/bin/dockerd"}, tt.flags...), major))
		})
	}
}

func TestCleanupDoesNotClearPendingOperationWhenOwnerIsGone(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "lab-0123456789abcdef01234567")
	require.NoError(t, os.Mkdir(dir, 0o700))
	closedLease, err := lockSession(context.Background(), dir, "owner.lock")
	require.NoError(t, err)
	require.NoError(t, closedLease.Close())
	owner, err := identifyProcess(os.Getpid())
	require.NoError(t, err)
	owner.StartTicks += "0"
	m := manifest{Version: protocolVersion, Owner: owner, Assets: true, DaemonMutationPending: true,
		labView: labView{ID: filepath.Base(dir), Generation: "generation", State: stateStarting}}
	require.NoError(t, writeManifest(dir, m))
	witness := filepath.Join(dir, "compose.json")
	require.NoError(t, os.WriteFile(witness, []byte("owned lifecycle state"), 0o600))
	require.Error(t, cleanupStaleLab(context.Background(), dir, m))
	fresh, err := readManifest(dir)
	require.NoError(t, err)
	assert.Equal(t, stateUnavailable, fresh.State)
	assert.True(t, fresh.DaemonMutationPending)
	assert.True(t, fresh.Assets)
	assert.FileExists(t, witness)
}

func TestRestartedDockerPeerCannotDischargeAnOldGeneration(t *testing.T) {
	p := processIdentity{PID: 123, BootID: "boot", StartTicks: "456"}
	d := dockerClient{identity: dockerIdentity{Socket: "/local/docker.sock", ID: "stable-engine-id", Peer: p}}
	m := manifest{Docker: d.identity}
	m.Docker.Peer.StartTicks = "789"
	_, err := d.ownedResources(context.Background(), m)
	require.Error(t, err)
}

func TestBazelArtifactUsesReportedPrivateExecutionRoot(t *testing.T) {
	ctx := context.Background()
	source, output := t.TempDir(), t.TempDir()
	root := filepath.Join(output, "execroot", "different_workspace_name")
	artifact := filepath.Join(root, "bazel-out", "config", "bin", "gateway")
	require.NoError(t, os.MkdirAll(filepath.Dir(artifact), 0o700))
	require.NoError(t, os.WriteFile(artifact, []byte("test artifact"), 0o600))
	bazel := filepath.Join(source, "tool", "bazel")
	require.NoError(t, os.MkdirAll(filepath.Dir(bazel), 0o700))
	writeLauncher := func(reported string) {
		t.Helper()
		script := fmt.Sprintf("#!/bin/sh\n[ \"$4\" = '--output_base=%s' ] || exit 2\ncase \"$5\" in\ninfo) printf '%%s\\n' '%s' ;;\ncquery) printf '%%s\\n' 'bazel-out/config/bin/gateway' ;;\n*) exit 3 ;;\nesac\n", output, reported)
		require.NoError(t, os.WriteFile(bazel, []byte(script), 0o700))
	}
	b := bazelBuild{source: source, cache: t.TempDir(), output: output}
	writeLauncher(root)
	detected, err := b.executionRoot(ctx)
	require.NoError(t, err)
	assert.Equal(t, root, detected)
	path, err := b.findOutput(ctx, detected, "//:gateway", "", "gateway")
	require.NoError(t, err)
	assert.Equal(t, artifact, path)

	outside := filepath.Join(source, "outside")
	require.NoError(t, os.WriteFile(outside, []byte("outside"), 0o600))
	require.NoError(t, os.Remove(artifact))
	require.NoError(t, os.Symlink(outside, artifact))
	_, err = b.findOutput(ctx, detected, "//:gateway", "", "gateway")
	require.Error(t, err)

	aliased := filepath.Join(output, "aliased")
	require.NoError(t, os.Symlink(source, aliased))
	writeLauncher(aliased)
	_, err = b.executionRoot(ctx)
	require.Error(t, err)
}
