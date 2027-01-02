// Copyright (c) 2025 Uber Technologies, Inc.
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

// Package merger defines the pluggable interface for version-control merge
// operations that Runway performs on behalf of its callers. Implementations
// resolve change URIs, apply changes to a merge target, and (for a committing
// merge) push the result and finalize the change lifecycle (e.g. close PRs).
package merger

//go:generate mockgen -source=merger.go -destination=mock/merger_mock.go -package=mock

import (
	"context"
	"errors"

	runwaymq "github.com/uber/submitqueue/api/runway/messagequeue"
	runwaypb "github.com/uber/submitqueue/api/runway/messagequeue/protopb"
)

// ErrConflict signals that the ordered steps could not be applied cleanly.
// Controllers treat this as an expected outcome (ack + publish a failure
// result), not an infrastructure error.
var ErrConflict = errors.New("merge conflict")

// ErrInvalidRequest signals that the request can never be applied as written —
// an unknown merge strategy, a malformed change URI, or an invalid strategy
// composition (e.g. PROMOTE mixed with other steps). Like ErrConflict it is a
// terminal outcome: retrying never succeeds, so controllers ack and publish a
// failure result rather than nacking into an infinite retry / dead-letter.
var ErrInvalidRequest = errors.New("invalid merge request")

// ErrRejected signals that the merge backend refused the steps without saying
// they conflict: the target moved past the commit to promote, or the backend
// reported a failure it does not separate from a rule or a moved head. Like
// ErrConflict it is terminal, but the change may still apply cleanly, so it is
// not classified as a conflict.
var ErrRejected = errors.New("merge rejected")

// ConflictError is an ErrConflict that names the paths that did not apply, for a
// merger that can tell. Files are repository-relative; empty when unknown.
type ConflictError struct {
	// Files are the conflicting paths, relative to the repository root.
	Files []string
	// Err is the underlying conflict error; it must wrap ErrConflict.
	Err error
}

func (e *ConflictError) Error() string { return e.Err.Error() }

func (e *ConflictError) Unwrap() error { return e.Err }

// FailureKind classifies a terminal merge error for a FAILED result.
func FailureKind(err error) runwaypb.FailureKind {
	switch {
	case errors.Is(err, ErrConflict):
		return runwaypb.FailureKind_FAILURE_KIND_CONFLICT
	case errors.Is(err, ErrInvalidRequest):
		return runwaypb.FailureKind_FAILURE_KIND_INVALID_REQUEST
	default:
		return runwaypb.FailureKind_FAILURE_KIND_UNSPECIFIED
	}
}

// ConflictingFiles returns the paths a ConflictError in err's chain names, or nil.
func ConflictingFiles(err error) []string {
	var conflict *ConflictError
	if errors.As(err, &conflict) {
		return conflict.Files
	}
	return nil
}

// IsTerminal reports whether err is a terminal merge outcome — one the client
// must be told about via a FAILED result rather than retried. Controllers use
// it to decide between publishing a FAILED result (ack) and nacking for retry.
func IsTerminal(err error) bool {
	return errors.Is(err, ErrConflict) || errors.Is(err, ErrInvalidRequest) || errors.Is(err, ErrRejected)
}

// Merger performs version-control operations against a single merge target.
// CheckMergeability and Merge accept the same MergeRequest payload; the
// behavioral difference is whether the result is committed to the remote.
type Merger interface {
	// CheckMergeability performs a dry-run merge without committing. The
	// returned MergeResult reports per-step mergeability; Outputs are empty.
	CheckMergeability(ctx context.Context, req *runwaymq.MergeRequest) (*runwaymq.MergeResult, error)
	// Merge applies the ordered steps, commits them to the remote, and reports
	// per-step Outputs (the VCS-neutral revision identifiers produced). Each
	// step lands atomically, in order, and Merge stops at the first that fails:
	// later steps are not attempted, earlier ones stay landed. On a terminal
	// error the result, when non-nil, lists the landed steps and the failed one.
	Merge(ctx context.Context, req *runwaymq.MergeRequest) (*runwaymq.MergeResult, error)
	// HasLanded reports whether the target holds every change of a request meant
	// for Merge, without writing to the target. It may miss a change that landed,
	// for example one that was edited or reverted afterwards. A terminal error
	// means that asking again cannot give an answer.
	HasLanded(ctx context.Context, req *runwaymq.MergeRequest) (bool, error)
}

// Config identifies the merge target a Merger instance operates on. The factory
// resolves deployment-specific details (remote URL, credentials) from this.
type Config struct {
	// QueueName is the caller-provided queue name from the MergeRequest.
	QueueName string
}

// Factory creates Merger instances bound to a merge target.
type Factory interface {
	// For returns a Merger instance configured for the given merge target.
	For(cfg Config) (Merger, error)
}
