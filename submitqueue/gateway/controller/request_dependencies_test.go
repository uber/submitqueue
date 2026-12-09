// Copyright (c) 2026 Uber Technologies, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package controller

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/uber-go/tally"
	shared "github.com/uber/submitqueue/submitqueue/core/dependencyobservation"
	"github.com/uber/submitqueue/submitqueue/entity"
	basestorage "github.com/uber/submitqueue/submitqueue/extension/storage"
	storemock "github.com/uber/submitqueue/submitqueue/extension/storage/mock"
	controllermock "github.com/uber/submitqueue/submitqueue/gateway/controller/mock"
	gwstorage "github.com/uber/submitqueue/submitqueue/gateway/extension/storage"
	gwmock "github.com/uber/submitqueue/submitqueue/gateway/extension/storage/mock"
	"go.uber.org/mock/gomock"
)

func dependencyReadObservation() entity.BatchDependencyProjection {
	return entity.BatchDependencyProjection{Coherent: true, Version: 1, Observation: entity.BatchDependencies{Queue: "queue-a", BatchID: "100", HeadState: entity.BatchStateSpeculating, HeadVersion: 4, PathSetVersion: 7, DependencyVersions: []entity.BatchDependencyVersion{{BatchID: "99", Version: 2}}, State: entity.DependencyObservationWaiting, ObservedAtMs: time.Now().UnixMilli(), PathID: "passed-path", Dependencies: []entity.RequestDependency{{RequestID: "9000", BatchID: "99", BatchState: entity.BatchStateLanding}}}}
}

func dependencyParentSummary() entity.RequestSummary {
	return entity.RequestSummary{Queue: "queue-a", RequestID: "8000", Version: 5, Status: entity.RequestStatusSpeculating, Metadata: map[string]string{"batch_id": "100", shared.AdmissionVersionMetadata: "4"}}
}

func dependencyReadController(ctrl *gomock.Controller, summary *controllermock.MockRequestSummaryController) (*RequestDependenciesController, *storemock.MockBatchDependencyProjectionStore) {
	store := storemock.NewMockBatchDependencyProjectionStore(ctrl)
	aggregate := gwmock.NewMockStorage(ctrl)
	aggregate.EXPECT().GetBatchDependencyProjectionStore().Return(store).AnyTimes()
	factory := gwmock.NewMockFactory(ctrl)
	factory.EXPECT().For(gwstorage.Config{QueueName: "queue-a"}).Return(aggregate, nil).AnyTimes()
	return NewRequestDependenciesController(summary, factory, tally.NoopScope), store
}

func TestDependencyReadEligibility(t *testing.T) {
	for _, scenario := range []string{"waiting", "not reported", "source unavailable", "missing snapshot", "incoherent", "semantic conflict", "coordinate conflict", "old timestamp", "future timestamp", "missing admission", "changed batch version", "source cancellation won", "other queue", "other head", "bad link", "oversized group"} {
		t.Run(scenario, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			summaries := controllermock.NewMockRequestSummaryController(ctrl)
			controller, store := dependencyReadController(ctrl, summaries)
			parent := dependencyParentSummary()
			projection := dependencyReadObservation()
			expected := entity.DependencyObservationUnavailable
			readSnapshot := true
			var readErr error
			switch scenario {
			case "waiting":
				expected = entity.DependencyObservationWaiting
			case "not reported":
				projection.Observation.State = entity.DependencyObservationNotReported
				projection.Observation.PathID = ""
				projection.Observation.Dependencies = nil
				expected = entity.DependencyObservationNotReported
			case "source unavailable":
				projection.Observation.State = entity.DependencyObservationUnavailable
				projection.Observation.PathID = ""
				projection.Observation.Dependencies = nil
			case "missing snapshot":
				readErr = basestorage.ErrNotFound
			case "incoherent":
				projection.Coherent = false
			case "semantic conflict":
				projection.Conflicted = true
			case "coordinate conflict":
				projection.CoordinatesConflicted = true
			case "old timestamp":
				projection.Observation.ObservedAtMs = time.Now().Add(-time.Minute).UnixMilli()
			case "future timestamp":
				projection.Observation.ObservedAtMs = time.Now().Add(time.Minute).UnixMilli()
			case "missing admission":
				delete(parent.Metadata, shared.AdmissionVersionMetadata)
				readSnapshot = false
			case "changed batch version":
				projection.Observation.HeadVersion++
			case "source cancellation won":
				projection.Observation.HeadState = entity.BatchStateCancelling
				projection.Observation.State = entity.DependencyObservationNotReported
				projection.Observation.PathID = ""
				projection.Observation.Dependencies = nil
			case "other queue":
				projection.Observation.Queue = "other"
			case "other head":
				projection.Observation.BatchID = "101"
			case "bad link":
				projection.Observation.Dependencies[0].RequestID = parent.RequestID
			case "oversized group":
				for i := 1; i <= shared.MaxLinks; i++ {
					projection.Observation.Dependencies = append(projection.Observation.Dependencies, entity.RequestDependency{RequestID: fmt.Sprint(9000 + i), BatchID: "99", BatchState: entity.BatchStateLanding})
				}
			}
			parentReads := 1
			if scenario == "waiting" || scenario == "not reported" || scenario == "source unavailable" {
				parentReads = 2
			}
			summaries.EXPECT().GetRequestSummaryByID(gomock.Any(), entity.GetRequestSummaryByIDRequest{Queue: parent.Queue, ID: parent.RequestID}).Return(parent, nil).Times(parentReads)
			if readSnapshot {
				store.EXPECT().Get(gomock.Any(), "100").Return(projection, readErr)
			}
			if scenario == "waiting" {
				summaries.EXPECT().GetRequestSummaryByID(gomock.Any(), entity.GetRequestSummaryByIDRequest{Queue: "queue-a", ID: "9000"}).Return(entity.RequestSummary{Queue: "queue-a", RequestID: "9000", Version: 3, Status: entity.RequestStatusLanding, Metadata: map[string]string{"batch_id": "99"}}, nil)
			}
			got, err := controller.GetRequestDependencies(t.Context(), entity.GetRequestSummaryByIDRequest{Queue: parent.Queue, ID: parent.RequestID})
			require.NoError(t, err)
			assert.Equal(t, expected, got.State)
			if expected != entity.DependencyObservationWaiting {
				assert.Empty(t, got.PathID)
				assert.Empty(t, got.Dependencies)
			} else {
				assert.Equal(t, projection.Observation.Dependencies, got.Dependencies)
			}
		})
	}
}

func TestDependencyReadOmitsWholeHiddenOrChangedGroup(t *testing.T) {
	for _, scenario := range []string{"hidden", "missing", "terminal", "wrong queue", "wrong request", "changed batch", "unstamped member"} {
		t.Run(scenario, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			summaries := controllermock.NewMockRequestSummaryController(ctrl)
			controller, store := dependencyReadController(ctrl, summaries)
			parent := dependencyParentSummary()
			projection := dependencyReadObservation()
			projection.Observation.Dependencies = append(projection.Observation.Dependencies, entity.RequestDependency{RequestID: "9001", BatchID: "99", BatchState: entity.BatchStateLanding})
			summaries.EXPECT().GetRequestSummaryByID(gomock.Any(), entity.GetRequestSummaryByIDRequest{Queue: parent.Queue, ID: parent.RequestID}).Return(parent, nil)
			store.EXPECT().Get(gomock.Any(), "100").Return(projection, nil)
			first := entity.RequestSummary{Queue: "queue-a", RequestID: "9000", Version: 3, Status: entity.RequestStatusLanding, Metadata: map[string]string{"batch_id": "99"}}
			second := first
			second.RequestID = "9001"
			second.Metadata = maps.Clone(first.Metadata)
			var err error
			switch scenario {
			case "hidden", "missing":
				err = errors.New("not visible")
			case "terminal":
				second.Status = entity.RequestStatusLanded
			case "wrong queue":
				second.Queue = "other"
			case "wrong request":
				second.RequestID = "9002"
			case "changed batch":
				second.Metadata["batch_id"] = "98"
			case "unstamped member":
				second.Metadata = nil
			}
			gomock.InOrder(summaries.EXPECT().GetRequestSummaryByID(gomock.Any(), entity.GetRequestSummaryByIDRequest{Queue: "queue-a", ID: "9000"}).Return(first, nil), summaries.EXPECT().GetRequestSummaryByID(gomock.Any(), entity.GetRequestSummaryByIDRequest{Queue: "queue-a", ID: "9001"}).Return(second, err))
			got, err := controller.GetRequestDependencies(t.Context(), entity.GetRequestSummaryByIDRequest{Queue: parent.Queue, ID: parent.RequestID})
			require.NoError(t, err)
			assert.Equal(t, entity.RequestDependencies{Queue: parent.Queue, RequestID: parent.RequestID, State: entity.DependencyObservationUnavailable}, got)
		})
	}
}

func TestDependencyReadParentRacesFailClosed(t *testing.T) {
	for _, scenario := range []string{"summary version", "admission version", "head generation", "cancelling", "landing", "terminal"} {
		t.Run(scenario, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			summaries := controllermock.NewMockRequestSummaryController(ctrl)
			controller, store := dependencyReadController(ctrl, summaries)
			parent := dependencyParentSummary()
			changed := parent
			changed.Metadata = maps.Clone(parent.Metadata)
			switch scenario {
			case "summary version":
				changed.Version++
			case "admission version":
				changed.Metadata[shared.AdmissionVersionMetadata] = "5"
			case "head generation":
				changed.Metadata["batch_id"] = "101"
			case "cancelling":
				changed.Status = entity.RequestStatusCancelling
			case "landing":
				changed.Status = entity.RequestStatusLanding
			case "terminal":
				changed.Status = entity.RequestStatusLanded
			}
			projection := dependencyReadObservation()
			member := entity.RequestSummary{Queue: "queue-a", RequestID: "9000", Version: 3, Status: entity.RequestStatusLanding, Metadata: map[string]string{"batch_id": "99"}}
			gomock.InOrder(summaries.EXPECT().GetRequestSummaryByID(gomock.Any(), entity.GetRequestSummaryByIDRequest{Queue: parent.Queue, ID: parent.RequestID}).Return(parent, nil), summaries.EXPECT().GetRequestSummaryByID(gomock.Any(), entity.GetRequestSummaryByIDRequest{Queue: "queue-a", ID: "9000"}).Return(member, nil), summaries.EXPECT().GetRequestSummaryByID(gomock.Any(), entity.GetRequestSummaryByIDRequest{Queue: parent.Queue, ID: parent.RequestID}).Return(changed, nil))
			store.EXPECT().Get(gomock.Any(), "100").Return(projection, nil)
			got, err := controller.GetRequestDependencies(t.Context(), entity.GetRequestSummaryByIDRequest{Queue: parent.Queue, ID: parent.RequestID})
			require.NoError(t, err)
			assert.Equal(t, entity.DependencyObservationUnavailable, got.State)
			assert.Empty(t, got.Dependencies)
			assert.Empty(t, got.PathID)
		})
	}
}

func TestDependencyReadAllParentsShareOneCohortProjection(t *testing.T) {
	ctrl := gomock.NewController(t)
	summaries := controllermock.NewMockRequestSummaryController(ctrl)
	controller, store := dependencyReadController(ctrl, summaries)
	projection := dependencyReadObservation()
	store.EXPECT().Get(gomock.Any(), "100").Return(projection, nil).Times(32)
	summaries.EXPECT().GetRequestSummaryByID(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, query entity.GetRequestSummaryByIDRequest) (entity.RequestSummary, error) {
		summary := dependencyParentSummary()
		summary.RequestID = query.ID
		if query.ID == "9000" {
			summary.Status = entity.RequestStatusLanding
			summary.Metadata = map[string]string{"batch_id": "99"}
		}
		return summary, nil
	}).Times(32 * 3)
	for i := 0; i < 32; i++ {
		got, err := controller.GetRequestDependencies(t.Context(), entity.GetRequestSummaryByIDRequest{Queue: "queue-a", ID: fmt.Sprint(8000 + i)})
		require.NoError(t, err)
		assert.Equal(t, entity.DependencyObservationWaiting, got.State)
		assert.Len(t, got.Dependencies, 1)
	}
}

func TestDependencyReadTwentyLinksBound(t *testing.T) {
	ctrl := gomock.NewController(t)
	summaries := controllermock.NewMockRequestSummaryController(ctrl)
	controller, store := dependencyReadController(ctrl, summaries)
	projection := dependencyReadObservation()
	projection.Observation.Dependencies = nil
	for i := 0; i < 20; i++ {
		projection.Observation.Dependencies = append(projection.Observation.Dependencies, entity.RequestDependency{RequestID: fmt.Sprint(9000 + i), BatchID: "99", BatchState: entity.BatchStateLanding})
	}
	store.EXPECT().Get(gomock.Any(), "100").Return(projection, nil)
	summaries.EXPECT().GetRequestSummaryByID(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, query entity.GetRequestSummaryByIDRequest) (entity.RequestSummary, error) {
		summary := dependencyParentSummary()
		summary.RequestID = query.ID
		if query.ID != "8000" {
			summary.Status = entity.RequestStatusLanding
			summary.Metadata = map[string]string{"batch_id": "99"}
		}
		return summary, nil
	}).Times(22)
	got, err := controller.GetRequestDependencies(t.Context(), entity.GetRequestSummaryByIDRequest{Queue: "queue-a", ID: "8000"})
	require.NoError(t, err)
	assert.Len(t, got.Dependencies, 20)
}

func TestDependencyReadNonSpeculatingParentNeverReadsObservation(t *testing.T) {
	for _, status := range []entity.RequestStatus{entity.RequestStatusLanded, entity.RequestStatusError, entity.RequestStatusCancelled, entity.RequestStatusCancelling, entity.RequestStatusLanding} {
		t.Run(string(status), func(t *testing.T) {
			ctrl := gomock.NewController(t)
			summaries := controllermock.NewMockRequestSummaryController(ctrl)
			controller, _ := dependencyReadController(ctrl, summaries)
			parent := dependencyParentSummary()
			parent.Status = status
			summaries.EXPECT().GetRequestSummaryByID(gomock.Any(), gomock.Any()).Return(parent, nil)
			got, err := controller.GetRequestDependencies(t.Context(), entity.GetRequestSummaryByIDRequest{Queue: "queue-a", ID: "8000"})
			require.NoError(t, err)
			assert.Equal(t, entity.DependencyObservationNotReported, got.State)
			assert.Empty(t, got.Dependencies)
		})
	}
}

func TestDependencyReadInheritsCallerCancellation(t *testing.T) {
	ctrl := gomock.NewController(t)
	summaries := controllermock.NewMockRequestSummaryController(ctrl)
	controller, store := dependencyReadController(ctrl, summaries)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	parent := dependencyParentSummary()
	summaries.EXPECT().GetRequestSummaryByID(ctx, entity.GetRequestSummaryByIDRequest{Queue: parent.Queue, ID: parent.RequestID}).Return(parent, nil)
	store.EXPECT().Get(ctx, "100").Return(dependencyReadObservation(), nil)
	summaries.EXPECT().GetRequestSummaryByID(ctx, entity.GetRequestSummaryByIDRequest{Queue: "queue-a", ID: "9000"}).DoAndReturn(func(context.Context, entity.GetRequestSummaryByIDRequest) (entity.RequestSummary, error) {
		cancel()
		return entity.RequestSummary{}, context.Canceled
	})
	got, err := controller.GetRequestDependencies(ctx, entity.GetRequestSummaryByIDRequest{Queue: parent.Queue, ID: parent.RequestID})
	require.ErrorIs(t, err, context.Canceled)
	assert.Empty(t, got.Dependencies)
}
