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

package storage

//go:generate mockgen -source=fix_report_store.go -destination=mock/fix_report_store_mock.go -package=mock

import (
	"context"

	"github.com/uber/submitqueue/stovepipe/entity"
)

// FixReportStore retains immutable executor reports within one queue.
type FixReportStore interface {
	// Create records the immutable report and ensures tracking state exists.
	// ErrAlreadyExists means the report already exists and tracking state is initialized.
	Create(context.Context, entity.FixReport) error
	// Get returns ErrNotFound when the key has no recorded report.
	Get(ctx context.Context, executorID, fixID, reportID string) (entity.FixReport, error)
	// AssociateRequest retains a request that accepted this fix; identical writes succeed.
	// This does not create a report. Association and progress reads use the authoritative store.
	AssociateRequest(ctx context.Context, executorID, fixID string, requestID int64) error
	// ListRequests returns the next page of associated request IDs in numeric order, strictly after afterID.
	ListRequests(ctx context.Context, executorID, fixID string, afterID int64, limit int) ([]int64, error)
	// GetTrackingState returns ErrNotFound until a durable report initializes the fix.
	// An unchecked report has an empty snapshot.
	GetTrackingState(ctx context.Context, executorID, fixID string) (entity.FixTrackingState, error)
	// UpdateTrackingState replaces progress without changing the callback payload.
	UpdateTrackingState(ctx context.Context, executorID, fixID string, snapshot entity.FixTrackingState, oldVersion, newVersion int32) error
}
