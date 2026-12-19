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
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"time"
)

const commandOutputLimit = 16 << 20

type boundedBuffer struct {
	buffer   bytes.Buffer
	overflow bool
}

func (b *boundedBuffer) Write(p []byte) (int, error) {
	n := len(p)
	if remaining := commandOutputLimit - b.buffer.Len(); remaining < n {
		p = p[:remaining]
		b.overflow = true
	}
	_, _ = b.buffer.Write(p)
	return n, nil
}

func (b *boundedBuffer) Bytes() []byte { return b.buffer.Bytes() }

func (b *boundedBuffer) String() string { return b.buffer.String() }

func processCommand(ctx context.Context, executable, dir string, env []string, args ...string) *exec.Cmd {
	cmd := exec.CommandContext(ctx, executable, args...)
	cmd.Dir, cmd.Env = dir, env
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error {
		err := syscall.Kill(-cmd.Process.Pid, syscall.SIGTERM)
		if errors.Is(err, syscall.ESRCH) {
			return os.ErrProcessDone
		}
		return err
	}
	cmd.WaitDelay = 3 * time.Second
	return cmd
}

func captureCommand(ctx context.Context, executable, dir string, env []string, input io.Reader, args ...string) ([]byte, error) {
	return captureLeasedCommand(ctx, executable, dir, env, input, nil, args...)
}

func captureLeasedCommand(ctx context.Context, executable, dir string, env []string, input io.Reader, lease *os.File, args ...string) ([]byte, error) {
	cmd := processCommand(ctx, executable, dir, env, args...)
	if lease != nil {
		// A surviving Docker child keeps cleanup fenced after abrupt owner death.
		cmd.ExtraFiles = []*os.File{lease}
	}
	var stdout, stderr boundedBuffer
	cmd.Stdin, cmd.Stdout, cmd.Stderr = input, &stdout, &stderr
	if err := cmd.Run(); err != nil {
		for _, reason := range []string{"permission denied", "certificate signed by unknown authority", "no space left on device", "no such image", "context canceled", "connection refused", "manifest unknown"} {
			if strings.Contains(strings.ToLower(stderr.String()), reason) {
				return nil, fmt.Errorf("%s %s: %s: %w", filepath.Base(executable), args[0], reason, err)
			}
		}
		return nil, fmt.Errorf("%s %s: %w", filepath.Base(executable), args[0], err)
	}
	if stdout.overflow || stderr.overflow {
		return nil, errors.New("command output exceeded its limit")
	}
	return stdout.Bytes(), nil
}

func inheritedEnv(names ...string) []string {
	var env []string
	for _, name := range names {
		if value, ok := os.LookupEnv(name); ok {
			env = append(env, name+"="+value)
		}
	}
	return env
}

func pathInside(path, root string) bool {
	rel, err := filepath.Rel(root, path)
	return err == nil && filepath.IsLocal(rel) && !strings.HasPrefix(rel, "../")
}
