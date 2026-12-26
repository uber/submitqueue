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

	"golang.org/x/sys/unix"
)

// readHiddenLabPassword owns the terminal read until echo has been restored.
func readHiddenLabPassword(ctx context.Context, fd int) (password string, err error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	original, err := unix.IoctlGetTermios(fd, unix.TCGETS)
	if err != nil {
		return "", err
	}
	settings := *original
	settings.Lflag &^= unix.ECHO | unix.ECHONL
	settings.Lflag |= unix.ICANON | unix.ISIG
	settings.Iflag &^= unix.IGNCR | unix.INLCR
	settings.Iflag |= unix.ICRNL
	if err := unix.SetNonblock(fd, true); err != nil {
		return "", err
	}
	if err := unix.IoctlSetTermios(fd, unix.TCSETS, &settings); err != nil {
		return "", err
	}
	defer func() {
		if err != nil {
			// Canonical reads can leave an overlong line queued for the user's shell.
			if flushErr := retryLabTerminalIoctl(func() error { return unix.IoctlSetInt(fd, unix.TCFLSH, unix.TCIFLUSH) }); flushErr != nil {
				err = errors.Join(err, fmt.Errorf("discard unread browser password input: %w", flushErr))
			}
		}
		if restoreErr := retryLabTerminalIoctl(func() error { return unix.IoctlSetTermios(fd, unix.TCSETS, original) }); restoreErr != nil {
			password = ""
			err = errors.Join(err, fmt.Errorf("restore browser password terminal modes: %w", restoreErr))
		}
	}()
	prompt := []byte("Browser password: ")
	if n, err := unix.Write(fd, prompt); err != nil || n != len(prompt) {
		return "", errors.New("cannot prompt for the browser password")
	}

	var line [maxLabPasswordBytes + 2]byte
	defer clear(line[:])
	poll := []unix.PollFd{{Fd: int32(fd), Events: unix.POLLIN}}
	for {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		// Poll in short intervals: canceling the startup context does not interrupt a terminal read.
		ready, err := unix.Poll(poll, 50)
		if errors.Is(err, unix.EINTR) || ready == 0 && err == nil {
			continue
		}
		if err != nil {
			return "", err
		}
		n, err := unix.Read(fd, line[:])
		if errors.Is(err, unix.EINTR) || errors.Is(err, unix.EAGAIN) {
			continue
		}
		if err != nil {
			return "", err
		}
		if n == 0 {
			return "", io.EOF
		}
		if err := ctx.Err(); err != nil {
			return "", err
		}
		return validateLabPassword(bytes.TrimSuffix(line[:n], []byte{'\n'}))
	}
}

func retryLabTerminalIoctl(operation func() error) error {
	for {
		err := operation()
		if !errors.Is(err, unix.EINTR) {
			return err
		}
	}
}
