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
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"syscall"
	"time"
)

const (
	stateStarting    = "starting"
	stateReady       = "ready"
	stateStopping    = "stopping"
	stateStopped     = "stopped"
	stateUnavailable = "unavailable"
	stateFloor       = 12 << 30
)

var sessionIDPattern = regexp.MustCompile(`^lab-[0-9a-f]{24}$`)

func validSessionID(id string) bool { return sessionIDPattern.MatchString(id) }

func randomHex(bytes int) string {
	b := make([]byte, bytes)
	_, _ = rand.Read(b) // crypto/rand.Read either fills the buffer or terminates the process.
	return hex.EncodeToString(b)
}

type sourceIdentity struct {
	Worktree    string `json:"worktree"`
	Head        string `json:"head"`
	Branch      string `json:"branch,omitempty"`
	Dirty       bool   `json:"dirty"`
	Fingerprint string `json:"fingerprint"`
}

type processIdentity struct {
	PID        int    `json:"pid"`
	BootID     string `json:"boot_id"`
	StartTicks string `json:"start_ticks"`
}

type labView struct {
	ID           string            `json:"session_id"`
	Generation   string            `json:"generation"`
	State        string            `json:"lifecycle"`
	Source       sourceIdentity    `json:"source"`
	ReadyAtMs    int64             `json:"ready_at_ms,omitempty"`
	BrowserURL   string            `json:"browser_url,omitempty"`
	Queue        string            `json:"queue"`
	SandboxBase  string            `json:"sandbox_base,omitempty"`
	ImageDigests map[string]string `json:"image_digests,omitempty"`
	Capabilities []string          `json:"capabilities,omitempty"`
	Actionable   bool              `json:"actionable"`
	Diagnostic   string            `json:"diagnostic,omitempty"`
}

type manifest struct {
	Version int `json:"version"`
	labView
	Owner                 processIdentity   `json:"owner"`
	Docker                dockerIdentity    `json:"docker"`
	Assets                bool              `json:"assets_planned"`
	Images                map[string]string `json:"images,omitempty"`
	DaemonMutationPending bool              `json:"daemon_mutation_pending"`
}

func stateRoot() (string, error) {
	root := os.Getenv("XDG_STATE_HOME")
	if root == "" {
		home, err := os.UserHomeDir()
		if err != nil {
			return "", err
		}
		root = filepath.Join(home, ".local", "state")
	}
	if !filepath.IsAbs(root) {
		return "", errors.New("XDG_STATE_HOME must be absolute")
	}
	return filepath.Join(root, "submitqueue-ui-lab"), nil
}

func privateDirectory(path string) error {
	info, err := os.Lstat(path)
	if err != nil {
		return err
	}
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok || !info.IsDir() || info.Mode().Perm() != 0o700 || int(stat.Uid) != os.Geteuid() {
		return errors.New("lab state directory must be owned by this user with mode 0700")
	}
	return nil
}

func ensureFreeSpace(path string) error {
	var stat syscall.Statfs_t
	if err := syscall.Statfs(path, &stat); err != nil {
		return err
	}
	if uint64(stat.Bavail)*uint64(stat.Bsize) < stateFloor {
		return fmt.Errorf("at least 12 GiB free required on %s", path)
	}
	return nil
}

func readManifest(dir string) (manifest, error) {
	if err := privateDirectory(dir); err != nil {
		return manifest{}, err
	}
	var m manifest
	b, err := os.ReadFile(filepath.Join(dir, "manifest.json"))
	if err != nil {
		return m, err
	}
	if err := json.Unmarshal(b, &m); err != nil {
		return m, err
	}
	if m.Version != protocolVersion || !validSessionID(m.ID) || filepath.Base(dir) != m.ID || m.Generation == "" {
		return m, errors.New("incompatible lab manifest or session identity")
	}
	return m, nil
}

func writeManifest(dir string, m manifest) error {
	f, err := os.CreateTemp(dir, ".manifest-")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	err = json.NewEncoder(f).Encode(m)
	if err := errors.Join(err, f.Sync(), f.Close()); err != nil {
		return err
	}
	return os.Rename(f.Name(), filepath.Join(dir, "manifest.json"))
}

func identifyProcess(pid int) (processIdentity, error) {
	boot, err := os.ReadFile("/proc/sys/kernel/random/boot_id")
	if err != nil {
		return processIdentity{}, err
	}
	p, err := os.ReadFile(filepath.Join("/proc", strconv.Itoa(pid), "stat"))
	if err != nil {
		return processIdentity{}, err
	}
	end := strings.LastIndexByte(string(p), ')')
	if end < 0 {
		return processIdentity{}, errors.New("invalid process stat")
	}
	fields := strings.Fields(string(p[end+1:]))
	if len(fields) < 20 {
		return processIdentity{}, errors.New("invalid process stat")
	}
	if fields[0] == "Z" {
		return processIdentity{}, os.ErrNotExist
	}
	return processIdentity{PID: pid, BootID: strings.TrimSpace(string(boot)), StartTicks: fields[19]}, nil
}

func lockSession(ctx context.Context, dir, name string) (*os.File, error) {
	f, err := os.OpenFile(filepath.Join(dir, name), os.O_CREATE|os.O_RDWR|syscall.O_NOFOLLOW, 0o600)
	if err != nil {
		return nil, err
	}
	for {
		err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
		if err == nil {
			return f, nil
		}
		if !errors.Is(err, syscall.EWOULDBLOCK) || ctx.Err() != nil {
			_ = f.Close()
			return nil, err
		}
		select {
		case <-ctx.Done():
			_ = f.Close()
			return nil, ctx.Err()
		case <-time.After(25 * time.Millisecond):
		}
	}
}

func ownerIsLive(dir string, m manifest) (bool, error) {
	if m.Owner.PID < 2 || m.Owner.StartTicks == "" || m.Owner.BootID == "" {
		return false, errors.New("owner identity is missing")
	}
	f, err := os.OpenFile(filepath.Join(dir, "owner.lock"), os.O_RDWR|syscall.O_NOFOLLOW, 0)
	if err != nil {
		return false, err
	}
	defer f.Close()
	err = syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
	if err != nil && !errors.Is(err, syscall.EWOULDBLOCK) {
		return false, err
	}
	identity, identityErr := identifyProcess(m.Owner.PID)
	if identityErr != nil && !errors.Is(identityErr, os.ErrNotExist) {
		return false, identityErr
	}
	if err != nil && identity == m.Owner {
		return true, nil
	}
	if err == nil && identity != m.Owner {
		return false, nil
	}
	return false, errors.New("session ownership is unverifiable")
}
