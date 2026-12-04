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

// Package storage holds SubmitQueue's persistence contracts: the store
// interfaces both services are written against, the error vocabulary their
// implementations return, and the queue config their factories resolve
// against. Which stores a service may reach is decided by its own aggregate —
// see submitqueue/gateway/extension/storage and
// submitqueue/orchestrator/extension/storage.
package storage

import (
	"errors"
	"fmt"

	"github.com/uber/submitqueue/platform/errs"
	"github.com/uber/submitqueue/platform/metrics"
)

// ErrNotFound is returned by storage implementations when the requested record is not found in the database.
var ErrNotFound = errors.New("record not found")

// IsNotFound returns true if any error in the error chain is a ErrNotFound.
func IsNotFound(err error) bool {
	return errors.Is(err, ErrNotFound)
}

// WrapNotFound wraps ErrNotFound with the original error from the storage implementation.
func WrapNotFound(err error) error {
	return fmt.Errorf("%w: %w", ErrNotFound, err)
}

// MetricsResultNotFound is the result tag CompleteReadMetricsOp records for a missing record.
const MetricsResultNotFound = "not_found"

// CompleteReadMetricsOp finishes a store read's metrics. A read that finds no
// record has answered the question rather than failed, so ErrNotFound is recorded
// as result=not_found instead of result=error; every other outcome is classified
// by metrics.Op.Complete. Updates finish with metrics.Op.Complete directly: an
// update whose row is missing is an anomaly and stays counted as an error.
func CompleteReadMetricsOp(op metrics.Op, err error) {
	if IsNotFound(err) {
		op.CompleteAs(MetricsResultNotFound)
		return
	}
	op.Complete(err)
}

// ErrAlreadyExists is returned by storage implementations when attempting to create a record with an ID that already exists.
var ErrAlreadyExists = errors.New("record already exists")

// MetricsResultAlreadyExists is the result tag CompleteCreateMetricsOp records for a record that already exists.
const MetricsResultAlreadyExists = "already_exists"

// CompleteCreateMetricsOp finishes the metrics of a create whose callers treat
// ErrAlreadyExists as success (a redelivery, a lost race, or a repair write), so
// the duplicate is recorded as result=already_exists. Every other outcome is
// classified by metrics.Op.Complete. A create whose callers fail on a duplicate
// finishes with metrics.Op.Complete, so the duplicate stays counted as an error.
func CompleteCreateMetricsOp(op metrics.Op, err error) {
	if errors.Is(err, ErrAlreadyExists) {
		op.CompleteAs(MetricsResultAlreadyExists)
		return
	}
	op.Complete(err)
}

// ErrVersionMismatch is returned by storage implementations when the expected entity version does not match the current version of the object.
// This is used to implement an optimistic locking mechanism, allowing multiple clients to update the same entity concurrently
// and either retry or implement idempotent operations. It is intrinsically a retryable infrastructure error.
var ErrVersionMismatch = errs.NewRetryableError(errors.New("version mismatch"))

// Config identifies the queue a Storage instance is resolved for. Like every
// other extension config, it carries only the queue name — everything an
// implementation needs beyond that is injected at construction by the
// integrator.
type Config struct {
	// QueueName is the name of the queue whose data the resolved Storage is
	// scoped to.
	QueueName string
}
