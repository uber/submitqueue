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
	"flag"
	"io"
	"os"
	"path/filepath"
	"slices"
	"time"

	gatefile "github.com/uber/submitqueue/platform/extension/consumergate/file"
)

const scopedTraffic = "scoped-traffic"
const mutationLimit = 14 * time.Second

// trafficOptions holds the scoped arguments for one sandbox traffic command.
type trafficOptions struct {
	queue      string
	ids        stringList
	request    string
	limit      int
	gateAction string
	scope      gateScope
	hold       string
}

type stringList []string

func (s *stringList) String() string { return "exact session change ID (repeatable)" }
func (s *stringList) Set(value string) error {
	if !changePattern.MatchString(value) {
		return errors.New("--change must be an exact session change ID")
	}
	*s = append(*s, value)
	return nil
}

func isTrafficCommand(name string) bool {
	return name == "change" || name == "land" || name == "requests" || name == "gate"
}

func parseTrafficFlags(name string, o *trafficOptions, f *flag.FlagSet, args []string) ([]string, error) {
	switch name {
	case "land":
		f.StringVar(&o.queue, "queue", "", "exact sandbox queue")
		f.Var(&o.ids, "change", "exact session change ID; repeat for one ordered stack")
	case "requests":
		f.StringVar(&o.queue, "queue", labQueue, "exact sandbox queue")
		f.StringVar(&o.request, "request", "", "exact opaque request ID")
		f.IntVar(&o.limit, "limit", 20, "maximum rows or history events")
	case "gate":
		if len(args) == 0 {
			return args, errors.New("gate requires list, close, or open")
		}
		o.gateAction, args = args[0], args[1:]
		if o.gateAction == "close" || o.gateAction == "open" {
			f.StringVar(&o.scope.Group, "group", "", "supported Runway consumer group")
			f.StringVar(&o.scope.Tenant, "tenant", "", "exact sandbox tenant")
			f.StringVar(&o.scope.Partition, "partition", "", "exact sandbox partition")
			if o.gateAction == "open" {
				f.StringVar(&o.hold, "hold", "", "matching hold ID")
			}
		} else if o.gateAction != "list" {
			return args, errors.New("gate requires list, close, or open")
		}
	}
	return args, nil
}

func runTrafficCommand(ctx context.Context, in io.Reader, out io.Writer, dir string, opts commandOptions, initial manifest) error {
	if !slices.Contains(initial.Capabilities, scopedTraffic) {
		return errors.New("this lab generation does not support traffic commands")
	}
	traffic := opts.traffic
	if (opts.name == "land" || opts.name == "requests") && traffic.queue != initial.Queue {
		return errors.New("queue does not match this lab's exact sandbox queue")
	}
	if opts.name == "gate" && traffic.gateAction != "list" {
		if _, err := labGateKey(traffic.scope); err != nil {
			return err
		}
	}
	ctx, cancel := context.WithTimeout(ctx, mutationLimit)
	defer cancel()
	var input changeInput
	if opts.name == "change" {
		if err := loadChangeInput(ctx, in, &input); err != nil {
			return err
		}
		if err := validateEdits(input); err != nil {
			return err
		}
	}
	var fence *os.File
	if opts.name == "change" || opts.name == "land" || opts.name == "gate" && traffic.gateAction != "list" {
		var err error
		fence, err = lockSession(ctx, dir, "mutation.lock")
		if err != nil {
			return err
		}
		defer fence.Close()
	}
	m, err := readManifest(dir)
	if err != nil {
		return err
	}
	if m.Generation != initial.Generation || m.State != stateReady || m.Owner != initial.Owner {
		return errors.New("session is not the selected ready generation")
	}
	live, err := ownerIsLive(dir, m)
	if err != nil || !live {
		return errors.New("session owner is not verifiably live")
	}
	d, resources, err := verifyLabResources(ctx, dir, m)
	if err != nil {
		return err
	}
	if err := confirmReadyGeneration(dir, m); err != nil {
		return err
	}
	switch opts.name {
	case "change":
		value, err := createSandboxChange(ctx, dir, m, input, fence)
		if err != nil {
			return err
		}
		return emitJSON(out, "created", value, nil)
	case "land":
		d.ownerLease = fence
		receipt, err := submitSandboxChanges(ctx, dir, m, d, resources, traffic.ids)
		if err != nil {
			return err
		}
		return emitJSON(out, receipt.State, receipt, nil)
	case "requests":
		value, err := runLabGateway(ctx, dir, d, resources, gatewayOperation{Generation: m.Generation, Action: "requests", Request: traffic.request, Limit: traffic.limit})
		if err != nil {
			return err
		}
		return emitJSON(out, value.State, value, nil)
	case "gate":
		if traffic.gateAction == "list" {
			values, err := listLabGates(ctx, dir)
			if err != nil {
				return err
			}
			return emitJSON(out, "ok", values, nil)
		}
		value, err := changeLabGate(ctx, gatefile.New(filepath.Join(dir, "gates")), traffic.scope, traffic.gateAction, traffic.hold)
		if err != nil {
			return err
		}
		return emitJSON(out, "ok", value, nil)
	}
	return errors.New("unsupported traffic command")
}

// loadChangeInput lets the one-shot change CLI exit on cancellation without waiting for stdin.
// A generic Reader cannot be interrupted; process exit ends a blocked read, and the buffered send never waits for the caller.
func loadChangeInput(ctx context.Context, in io.Reader, result *changeInput) error {
	type parsed struct {
		input changeInput
		err   error
	}
	ready := make(chan parsed, 1)
	go func() {
		var input changeInput
		err := decodeBoundedJSON(in, maxChangeInput, &input)
		ready <- parsed{input: input, err: err}
	}()
	select {
	case p := <-ready:
		if err := ctx.Err(); err != nil {
			return err
		}
		*result = p.input
		return p.err
	case <-ctx.Done():
		return ctx.Err()
	}
}
