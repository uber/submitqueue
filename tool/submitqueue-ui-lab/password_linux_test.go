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
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"strings"
	"syscall"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

func TestLabPasswordRestoresTerminal(t *testing.T) {
	const testPassword = "synthetic-local-password"
	if mode := os.Getenv("SQ_LAB_TEST_PTY_CHILD"); mode != "" {
		ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer cancel()
		password, err := readLabPassword(ctx, true)
		switch mode {
		case "success":
			if err == nil && password == testPassword {
				os.Exit(0)
			}
		case "overlong":
			if err != nil && password == "" {
				os.Exit(0)
			}
		default:
			if errors.Is(err, context.Canceled) {
				os.Exit(0)
			}
		}
		os.Exit(2)
	}
	for _, mode := range []string{"ctrl-c", "sigterm", "success", "overlong"} {
		t.Run(mode, func(t *testing.T) {
			master, err := unix.Open("/dev/ptmx", unix.O_RDWR|unix.O_NOCTTY|unix.O_CLOEXEC, 0)
			require.NoError(t, err)
			pty := os.NewFile(uintptr(master), "lab-password-pty")
			t.Cleanup(func() { _ = pty.Close() })
			require.NoError(t, unix.IoctlSetPointerInt(master, unix.TIOCSPTLCK, 0))
			id, err := unix.IoctlGetInt(master, unix.TIOCGPTN)
			require.NoError(t, err)
			terminal, err := os.OpenFile(fmt.Sprintf("/dev/pts/%d", id), os.O_RDWR|unix.O_NOCTTY, 0)
			require.NoError(t, err)
			t.Cleanup(func() { _ = terminal.Close() })
			original, err := unix.IoctlGetTermios(master, unix.TCGETS)
			require.NoError(t, err)
			require.NotZero(t, original.Lflag&unix.ECHO)
			child := exec.Command(os.Args[0], "-test.run=^TestLabPasswordRestoresTerminal$")
			child.Stdin, child.Stdout, child.Stderr = terminal, terminal, terminal
			child.Env = append(os.Environ(), "SQ_LAB_TEST_PTY_CHILD="+mode)
			child.SysProcAttr = &syscall.SysProcAttr{Setsid: true, Setctty: true, Ctty: 0}
			require.NoError(t, child.Start())
			waited := false
			defer func() {
				if !waited {
					_ = child.Process.Kill()
					_ = child.Wait()
				}
			}()
			if mode != "overlong" {
				require.NoError(t, terminal.Close())
			}
			prompt := make([]byte, len("Browser password: "))
			_, err = io.ReadFull(pty, prompt)
			require.NoError(t, err)
			require.Equal(t, "Browser password: ", string(prompt))
			hidden, err := unix.IoctlGetTermios(master, unix.TCGETS)
			require.NoError(t, err)
			require.Zero(t, hidden.Lflag&unix.ECHO)
			switch mode {
			case "ctrl-c":
				_, err = unix.Write(master, []byte{3})
			case "sigterm":
				err = child.Process.Signal(syscall.SIGTERM)
			case "success":
				_, err = unix.Write(master, []byte(testPassword+"\n"))
			case "overlong":
				_, err = unix.Write(master, []byte(strings.Repeat("x", 300)+testPassword+"\n"))
			}
			require.NoError(t, err)
			err = child.Wait()
			waited = true
			require.NoError(t, err)
			restored, err := unix.IoctlGetTermios(master, unix.TCGETS)
			require.NoError(t, err)
			assert.Equal(t, original, restored)
			if mode == "overlong" {
				fd := int(terminal.Fd())
				require.NoError(t, unix.SetNonblock(fd, true))
				var residue [64]byte
				n, err := unix.Read(fd, residue[:])
				assert.LessOrEqual(t, n, 0)
				require.ErrorIs(t, err, unix.EAGAIN)
				require.NoError(t, terminal.Close())
			}
			shown, err := io.ReadAll(pty)
			require.ErrorIs(t, err, unix.EIO)
			assert.NotContains(t, string(shown), testPassword)
		})
	}
}
