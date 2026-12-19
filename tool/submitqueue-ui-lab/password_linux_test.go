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
	"os"
	"os/exec"
	"os/signal"
	"syscall"
	"testing"
	"time"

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
		if mode == "success" && err == nil && password == testPassword || mode != "success" && errors.Is(err, context.Canceled) {
			os.Exit(0)
		}
		os.Exit(2)
	}
	for _, mode := range []string{"ctrl-c", "sigterm", "success"} {
		t.Run(mode, func(t *testing.T) {
			master, err := unix.Open("/dev/ptmx", unix.O_RDWR|unix.O_NOCTTY|unix.O_CLOEXEC|unix.O_NONBLOCK, 0)
			require.NoError(t, err)
			t.Cleanup(func() { _ = unix.Close(master) })
			require.NoError(t, unix.IoctlSetPointerInt(master, unix.TIOCSPTLCK, 0))
			id, err := unix.IoctlGetInt(master, unix.TIOCGPTN)
			require.NoError(t, err)
			terminal, err := os.OpenFile(fmt.Sprintf("/dev/pts/%d", id), os.O_RDWR|unix.O_NOCTTY, 0)
			require.NoError(t, err)
			t.Cleanup(func() { _ = terminal.Close() })
			fd := int(terminal.Fd())
			original, err := unix.IoctlGetTermios(fd, unix.TCGETS)
			require.NoError(t, err)
			require.NotZero(t, original.Lflag&unix.ECHO)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			child := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestLabPasswordRestoresTerminal$")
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
			var shown []byte
			var buffer [256]byte
			for !bytes.Contains(shown, []byte("Browser password: ")) && ctx.Err() == nil {
				n, err := unix.Read(master, buffer[:])
				if n > 0 {
					shown = append(shown, buffer[:n]...)
				}
				if !errors.Is(err, unix.EAGAIN) && !errors.Is(err, unix.EINTR) {
					require.NoError(t, err)
				}
				time.Sleep(5 * time.Millisecond)
			}
			require.Contains(t, string(shown), "Browser password: ")
			hidden, err := unix.IoctlGetTermios(fd, unix.TCGETS)
			require.NoError(t, err)
			require.Zero(t, hidden.Lflag&unix.ECHO)
			switch mode {
			case "ctrl-c":
				_, err = unix.Write(master, []byte{3})
			case "sigterm":
				err = child.Process.Signal(syscall.SIGTERM)
			case "success":
				_, err = unix.Write(master, []byte(testPassword+"\n"))
			}
			require.NoError(t, err)
			err = child.Wait()
			waited = true
			require.NoError(t, err)
			restored, err := unix.IoctlGetTermios(fd, unix.TCGETS)
			require.NoError(t, err)
			assert.Equal(t, original, restored)
			for {
				n, _ := unix.Read(master, buffer[:])
				if n <= 0 {
					break
				}
				shown = append(shown, buffer[:n]...)
			}
			assert.NotContains(t, string(shown), testPassword)
		})
	}
}
