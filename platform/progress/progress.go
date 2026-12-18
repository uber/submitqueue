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

// Package progress defines checkpoints and blocking-work scopes for long-running work.
package progress

//go:generate mockgen -source=progress.go -destination=mock/progress_mock.go -package=mock

import "context"

// Reporter observes progress during long-running work.
// Implementations must support concurrent calls.
type Reporter interface {
	// Checkpoint reports completed work. Work must stop and return any error.
	Checkpoint(ctx context.Context) error

	// WaitFor runs work that may block without reaching a checkpoint. It may
	// supply a child context; work must use that context for cancellation.
	// WaitFor calls work at most once, never returns while work is still running,
	// and returns an error if either work or the reporting scope fails.
	WaitFor(ctx context.Context, work func(context.Context) error) error
}
