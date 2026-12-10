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

// Package progress defines synchronous checkpoints for long-running work.
package progress

import "context"

// Reporter observes progress using a caller-defined action.
// Callers must propagate errors and finish all reports before returning.
// Concurrency support is determined by the supplied implementation.
type Reporter interface {
	// Checkpoint reports completed work.
	Checkpoint(ctx context.Context) error

	// BeforeBlocking reports an upcoming operation bounded by timeoutMs.
	// timeoutMs must be positive. The action decides how to respond;
	// reporting does not impose an execution deadline.
	BeforeBlocking(ctx context.Context, timeoutMs int64) error
}

// Func adapts a caller's action to Reporter. The action receives zero for a
// checkpoint or the timeout supplied to BeforeBlocking. It must not be nil.
type Func func(ctx context.Context, timeoutMs int64) error

func (f Func) Checkpoint(ctx context.Context) error {
	return f(ctx, 0)
}

func (f Func) BeforeBlocking(ctx context.Context, timeoutMs int64) error {
	return f(ctx, timeoutMs)
}
