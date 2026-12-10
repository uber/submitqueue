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

// Reporter must be scoped to one operation and may be called concurrently.
// Callers must propagate checkpoint errors and finish all calls before returning.
// Reporting progress does not impose an execution deadline.
type Reporter interface {
	// Checkpoint reports completed work.
	Checkpoint(ctx context.Context) error

	// BeforeBlocking reserves time for an operation bounded by timeoutMs.
	// timeoutMs must be positive. The caller must enforce that operation's
	// deadline and honor cancellation; this method does not start a timer for it.
	BeforeBlocking(ctx context.Context, timeoutMs int64) error
}
