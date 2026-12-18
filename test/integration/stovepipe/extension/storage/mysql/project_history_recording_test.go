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

package mysql

import (
	"context"
	"database/sql"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/uber-go/tally"
	entityqueue "github.com/uber/submitqueue/platform/base/messagequeue"
	"github.com/uber/submitqueue/platform/consumer"
	consumermock "github.com/uber/submitqueue/platform/consumer/mock"
	"github.com/uber/submitqueue/stovepipe/controller/projecttrack"
	mq "github.com/uber/submitqueue/stovepipe/core/messagequeue"
	"github.com/uber/submitqueue/stovepipe/core/queueconfig"
	"github.com/uber/submitqueue/stovepipe/core/requestlog"
	"github.com/uber/submitqueue/stovepipe/entity"
	configmock "github.com/uber/submitqueue/stovepipe/extension/queueconfig/mock"
	"github.com/uber/submitqueue/stovepipe/extension/storage"
	"go.uber.org/mock/gomock"
	"go.uber.org/zap"
)

func seedProjectHistoryRequest(t *testing.T, ctx context.Context, stores storage.Storage, queue string, id int64, acceptedAtMs int64, projects map[string]float64) entity.RequestSummary {
	t.Helper()
	request := entity.Request{ID: id, Queue: queue, URI: "commit/" + entity.FormatRequestID(id), State: entity.RequestStateFailed, BuildStrategy: entity.BuildStrategyFull,
		BuildID: "build/" + entity.FormatRequestID(id), TerminalBuildID: "build/" + entity.FormatRequestID(id), Version: 1}
	require.NoError(t, stores.GetRequestStore().Create(ctx, request))
	require.NoError(t, stores.GetRequestStore().Update(ctx, request, 1, 2))
	request.Version = 2
	summary := entity.RequestSummary{Queue: queue, RequestID: id, AcceptedAtMs: acceptedAtMs, Version: 1}
	require.NoError(t, stores.GetRequestSummaryStore().Create(ctx, summary))
	require.NoError(t, stores.GetRequestAcceptanceStore().Create(ctx, entity.RequestAcceptance{Queue: queue, RequestID: id, AcceptedAtMs: acceptedAtMs}))
	for _, log := range []entity.RequestLog{
		requestlog.NewRequestEventLog(request, entity.RequestEventProjectAnalysisCompleted, request.TerminalBuildID, nil),
		requestlog.NewRequestEventLog(request, entity.RequestEventProjectFactsRecorded, "all", nil),
	} {
		log.TimestampMs = 1000
		require.NoError(t, stores.GetRequestLogStore().Create(ctx, log))
	}
	for project, degree := range projects {
		require.NoError(t, stores.GetValidationFactStore().Create(ctx, entity.ValidationFact{URI: request.URI, RequestID: id, Project: project, Degree: degree, CreatedAt: 1000}))
	}
	return summary
}

func processProjectHistoryRequest(t *testing.T, ctx context.Context, processor consumer.Controller, queue string, id int64) error {
	t.Helper()
	payload, err := mq.Marshal(&mq.ProjectTrack{QueueName: queue, RequestId: id})
	require.NoError(t, err)
	delivery := consumermock.NewMockDelivery(gomock.NewController(t))
	delivery.EXPECT().Message().Return(entityqueue.Message{ID: "track/" + entity.FormatRequestID(id), Tenant: queue, PartitionKey: queue, Payload: payload})
	return processor.Process(ctx, delivery)
}

func newProjectHistoryTracker(t *testing.T, factory storage.Factory, queue string) *projecttrack.Controller {
	t.Helper()
	configs := configmock.NewMockStore(gomock.NewController(t))
	configs.EXPECT().Get(gomock.Any(), queue).Return(queueconfig.QueueConfig{Name: queue, Stages: queueconfig.DefaultStages()}, nil).AnyTimes()
	return projecttrack.NewController(zap.NewNop().Sugar(), tally.NoopScope, factory, configs, mq.TopicKeyProjectTrack, "history-test")
}

func testProjectHistoryRecording(t *testing.T, ctx context.Context, db *sql.DB, factory storage.Factory) {
	const queue = "project-history-recording"
	stores, err := factory.For(storage.Config{QueueName: queue})
	require.NoError(t, err)
	tracker := newProjectHistoryTracker(t, factory, queue)
	for i, id := range []int64{9, 10} {
		seedProjectHistoryRequest(t, ctx, stores, queue, id, int64(100+i*100), map[string]float64{"a": 0, "b": 1})
		require.NoError(t, processProjectHistoryRequest(t, ctx, tracker, queue, id))
		require.NoError(t, processProjectHistoryRequest(t, ctx, tracker, queue, id))
	}
	bounds := storage.RequestAcceptanceRange{AcceptedBeforeMs: 1000, Limit: 10}
	entries, err := stores.GetProjectLogByAcceptanceStore().List(ctx, bounds)
	require.NoError(t, err)
	require.Equal(t, []entity.ProjectLogByAcceptance{{AcceptedAtMs: 200, RequestID: int64(10)}, {AcceptedAtMs: 100, RequestID: int64(9)}}, entries)
	for _, project := range []string{"a", "b"} {
		got, err := stores.GetProjectLogByAcceptanceStore().ListByProject(ctx, project, bounds)
		require.NoError(t, err)
		want := append([]entity.ProjectLogByAcceptance{}, entries...)
		for i := range want {
			want[i].Project = project
		}
		require.Equal(t, want, got)
	}
	// Recovery must finish ordering writes for an observation retained before a metadata-read failure.
	summary := seedProjectHistoryRequest(t, ctx, stores, queue, int64(11), 250, map[string]float64{"a": 0})
	_, err = db.ExecContext(ctx, "DELETE FROM request_summary WHERE queue = ? AND request_id = ?", queue, int64(11))
	require.NoError(t, err)
	require.ErrorIs(t, processProjectHistoryRequest(t, ctx, tracker, queue, int64(11)), storage.ErrNotFound)
	retained, err := stores.GetProjectLogStore().Get(ctx, "a", 11)
	require.NoError(t, err)
	state, err := stores.GetProjectSummaryStore().Get(ctx, "a")
	require.NoError(t, err)
	require.Equal(t, int64(10), state.RequestID)
	recovery := projecttrack.NewDLQController(zap.NewNop().Sugar(), tally.NoopScope, factory, mq.TopicKeyProjectTrack, "history-recovery")
	require.ErrorIs(t, processProjectHistoryRequest(t, ctx, recovery, queue, int64(11)), storage.ErrNotFound)
	require.NoError(t, stores.GetRequestSummaryStore().Create(ctx, summary))
	require.NoError(t, processProjectHistoryRequest(t, ctx, recovery, queue, int64(11)))
	checkpoint, err := stores.GetProjectTrackingStore().Get(ctx)
	require.NoError(t, err)
	require.Equal(t, entity.ProjectTrackingPhaseAbandoned, checkpoint.Phase)
	got, err := stores.GetProjectLogStore().Get(ctx, "a", 11)
	require.NoError(t, err)
	require.Equal(t, retained, got)
	for _, project := range []string{"", "a"} {
		var got []entity.ProjectLogByAcceptance
		if project == "" {
			got, err = stores.GetProjectLogByAcceptanceStore().List(ctx, bounds)
		} else {
			got, err = stores.GetProjectLogByAcceptanceStore().ListByProject(ctx, project, bounds)
		}
		require.NoError(t, err)
		require.Len(t, got, 3)
		require.Equal(t, entity.ProjectLogByAcceptance{Project: project, AcceptedAtMs: 250, RequestID: int64(11)}, got[0])
	}
}
