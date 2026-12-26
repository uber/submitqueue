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

// Command submitqueue-ui-lab owns disposable, local SubmitQueue UI sessions.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"runtime"
	"syscall"
	"time"
)

const (
	protocolVersion = 1
	labQueue        = "demo-queue"
	usage           = `Submitqueue UI Lab

  submitqueue-ui-lab resolve-worktree --path ABS [--json]
  submitqueue-ui-lab start --worktree PATH [--include-dirty] [--prompt-password] [--json]
  submitqueue-ui-lab sessions [--json]
  submitqueue-ui-lab inspect SESSION [--json]
  submitqueue-ui-lab credentials SESSION
  submitqueue-ui-lab cleanup SESSION [--json]
  submitqueue-ui-lab change SESSION --json
  submitqueue-ui-lab land SESSION --queue QUEUE --change ID [--change ID ...] --json
  submitqueue-ui-lab requests SESSION [--queue QUEUE] [--request SQID] [--limit N] --json
  submitqueue-ui-lab gate SESSION list --json
  submitqueue-ui-lab gate SESSION close --group GROUP --tenant QUEUE --partition QUEUE --json
  submitqueue-ui-lab gate SESSION open --group GROUP --tenant QUEUE --partition QUEUE --hold ID --json

Start owns the session in the foreground. Interrupt that process to stop it.
Cleanup only removes a verifiably stale session; it never interrupts an owner.
`
)

type commandOptions struct {
	name           string
	id             string
	worktree       string
	includeDirty   bool
	promptPassword bool
	traffic        trafficOptions
	json           bool
}

type envelope struct {
	Version      int    `json:"version"`
	State        string `json:"state"`
	ObservedAtMs int64  `json:"observed_at_ms"`
	Data         any    `json:"data,omitempty"`
	Error        string `json:"error,omitempty"`
}

func emitJSON(out io.Writer, state string, data any, err error) error {
	e := envelope{Version: protocolVersion, State: state, ObservedAtMs: time.Now().UnixMilli(), Data: data}
	if err != nil {
		e.Error = err.Error()
	}
	return json.NewEncoder(out).Encode(e)
}

func parseCommand(args []string) (commandOptions, error) {
	if len(args) == 0 {
		return commandOptions{}, errors.New("a command is required")
	}
	o := commandOptions{name: args[0]}
	args = args[1:]
	f := flag.NewFlagSet(o.name, flag.ContinueOnError)
	f.SetOutput(io.Discard)
	if o.name != "credentials" {
		f.BoolVar(&o.json, "json", false, "emit a versioned JSON result")
	}
	switch o.name {
	case "resolve-worktree":
		f.StringVar(&o.worktree, "path", "", "existing directory inside a trusted checkout")
	case "start":
		f.StringVar(&o.worktree, "worktree", "", "existing trusted source checkout")
		f.BoolVar(&o.includeDirty, "include-dirty", false, "allow changed tracked and untracked inputs")
		f.BoolVar(&o.promptPassword, "prompt-password", false, "read a browser password from the controlling terminal")
	case "sessions":
	case "inspect", "credentials", "cleanup", "change", "land", "requests", "gate":
		if len(args) == 0 || !validSessionID(args[0]) {
			return o, errors.New("an exact session ID is required")
		}
		o.id, args = args[0], args[1:]
		var err error
		args, err = parseTrafficFlags(o.name, &o.traffic, f, args)
		if err != nil {
			return o, err
		}
	default:
		return o, fmt.Errorf("unknown command %q", o.name)
	}
	if err := f.Parse(args); err != nil {
		return o, err
	}
	if o.name == "resolve-worktree" && (o.worktree == "" || f.NArg() != 0) {
		return o, errors.New("resolve-worktree requires --path ABS and no positional arguments")
	}
	if isTrafficCommand(o.name) && !o.json {
		return o, errors.New("traffic commands require --json")
	}
	if f.NArg() != 0 || (o.name == "start" && o.worktree == "") {
		return o, errors.New("unexpected arguments or missing --worktree PATH")
	}
	return o, nil
}

func runCLI(ctx context.Context, args []string, out, diagnostic io.Writer) int {
	if len(args) == 1 && (args[0] == "help" || args[0] == "-h" || args[0] == "--help") {
		_, _ = io.WriteString(out, usage)
		return 0
	}
	opts, err := parseCommand(args)
	if err == nil && runtime.GOOS != "linux" {
		err = errors.New("Submitqueue UI Lab requires Linux with a local Docker daemon")
	}
	if err == nil {
		err = runCommand(ctx, opts, out, diagnostic)
	}
	if err != nil {
		_, _ = fmt.Fprintln(diagnostic, err)
		if opts.json && opts.name != "start" {
			state := "error"
			if opts.name == "land" {
				state = "failed"
			}
			_ = emitJSON(out, state, nil, err)
		}
		return 1
	}
	return 0
}

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if len(os.Args) == 2 && os.Args[1] == gatewayControlCommand {
		if err := runGatewayControl(ctx, os.Stdin, os.Stdout); err != nil {
			_, _ = fmt.Fprintln(os.Stderr, "gateway control did not produce a confirmed response")
			os.Exit(1)
		}
		return
	}
	os.Exit(runCLI(ctx, os.Args[1:], os.Stdout, os.Stderr))
}
