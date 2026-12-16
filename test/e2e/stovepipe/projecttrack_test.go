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

package e2e_test

import (
	"time"

	"github.com/stretchr/testify/require"
	"github.com/uber-go/tally"
	entityqueue "github.com/uber/submitqueue/platform/base/messagequeue"
	"github.com/uber/submitqueue/platform/consumer"
	queuemysql "github.com/uber/submitqueue/platform/extension/messagequeue/mysql"
	"github.com/uber/submitqueue/platform/publish"
	stovepipemq "github.com/uber/submitqueue/stovepipe/core/messagequeue"
	"github.com/uber/submitqueue/stovepipe/core/requestlog"
	"github.com/uber/submitqueue/stovepipe/entity"
	"github.com/uber/submitqueue/stovepipe/extension/storage"
	"go.uber.org/zap"
)

const (
	projectTrackingQueue    = "e2e-stovepipe/project-tracking"
	projectTrackingDLQQueue = "e2e-stovepipe/project-tracking-dlq"
)

func (s *StovepipeE2ESuite) awaitProjectTracking(queue string, requestID int64, phase entity.ProjectTrackingPhase) entity.ProjectTrackingState {
	s.T().Helper()
	store, err := s.appStorage.For(queue)
	require.NoError(s.T(), err)
	var checkpoint entity.ProjectTrackingState
	pollUntil(convergencePollInterval, func() bool {
		checkpoint, err = store.GetProjectTrackingStore().Get(s.ctx)
		if storage.IsNotFound(err) {
			return false
		}
		require.NoError(s.T(), err)
		return checkpoint.RequestID == requestID && checkpoint.Phase == phase
	})
	return checkpoint
}

func (s *StovepipeE2ESuite) TestProjectTracking_FinalizesAfterAnalysis() {
	t := s.T()
	requestID := s.ingest(projectTrackingQueue)
	s.awaitProjectTracking(projectTrackingQueue, requestID, entity.ProjectTrackingPhaseFinalized)
	store, err := s.appStorage.For(projectTrackingQueue)
	require.NoError(t, err)
	request, err := store.GetRequestStore().Get(s.ctx, requestID)
	require.NoError(t, err)
	require.Equal(t, entity.RequestStateSucceeded, request.State)
	completion := requestlog.NewRequestEventLog(request, entity.RequestEventProjectAnalysisCompleted, request.TerminalBuildID, nil)
	_, err = store.GetRequestLogStore().Get(s.ctx, requestID, completion.ID)
	require.NoError(t, err)
}

func (s *StovepipeE2ESuite) TestProjectTracking_DLQRepairsBeforeNextRequest() {
	t := s.T()
	const queue = projectTrackingDLQQueue
	store, err := s.appStorage.For(queue)
	require.NoError(t, err)
	request := entity.Request{
		ID: 100, Queue: queue, URI: "git://" + queue + "/failed",
		State:         entity.RequestStateAccepted,
		BuildStrategy: entity.BuildStrategyFull, Version: 1,
	}
	require.NoError(t, store.GetRequestStore().Create(s.ctx, request))
	requestMaterializer := requestlog.NewMaterializer(tally.NoopScope)
	require.NoError(t, requestMaterializer.PersistLog(s.ctx, store, requestlog.NewRequestStateLog(request, entity.RequestOutcomeReasonUnknown)))
	request.State, request.TerminalBuildID = entity.RequestStateFailed, "build/100"
	require.NoError(t, store.GetRequestStore().Update(s.ctx, request, request.Version, request.Version+1))
	request.Version++
	abandonment := requestlog.NewRequestEventLog(request, entity.RequestEventProjectAnalysisAbandoned, "projects", nil)
	abandonment.TimestampMs = time.Now().UnixMilli()
	require.NoError(t, store.GetRequestLogStore().Create(s.ctx, abandonment))
	summary := entity.ProjectSummary{
		Project: "p", RequestID: request.ID, Degree: entity.DegreeBroken,
		ChangedAtMs: time.Now().UnixMilli(), FirstBrokenRequestID: request.ID,
		BrokenSinceMs: time.Now().UnixMilli(), Version: 1,
	}
	require.NoError(t, store.GetProjectSummaryStore().Create(s.ctx, summary))
	require.NoError(t, store.GetProjectTrackingStore().Create(s.ctx, entity.ProjectTrackingState{
		RequestID: request.ID, Phase: entity.ProjectTrackingPhaseRefreshing, CursorProject: summary.Project, Version: 1,
	}))

	mq, err := queuemysql.NewQueue(queuemysql.Params{
		DB: s.queueDB, Logger: zap.NewNop(), MetricsScope: tally.NoopScope, Tenants: []string{queue},
	})
	require.NoError(t, err)
	defer func() { require.NoError(t, mq.Close()) }()
	registry, err := consumer.NewTopicRegistry([]consumer.TopicConfig{
		{Key: stovepipemq.TopicKeyProjectTrack, Name: "projecttrack", Queue: mq},
	})
	require.NoError(t, err)

	payload, err := stovepipemq.Marshal(&stovepipemq.ProjectTrack{QueueName: queue, RequestId: request.ID})
	require.NoError(t, err)
	require.NoError(t, publish.Message(entityqueue.WithQueueName(s.ctx, queue), registry, stovepipemq.TopicKeyProjectTrack, publish.MessageParams{
		Tenant: queue, ID: publish.IntentID(entity.FormatRequestID(request.ID), "projects"), Payload: payload, PartitionKey: queue,
	}))
	s.awaitProjectTracking(queue, request.ID, entity.ProjectTrackingPhaseAbandoned)
	repaired, err := store.GetProjectSummaryStore().Get(s.ctx, summary.Project)
	require.NoError(t, err)
	require.Greater(t, repaired.Version, summary.Version)
	summary.Version = repaired.Version
	require.Equal(t, summary, repaired)
	entry, err := store.GetBrokenProjectStore().Get(s.ctx, summary.Project)
	require.NoError(t, err)
	require.Equal(t, request.ID, entry.FirstBrokenRequestID)
	observed, err := store.GetProjectLogStore().Get(s.ctx, summary.Project, request.ID)
	require.NoError(t, err)
	require.Equal(t, summary.Degree, observed.Degree)
	require.Equal(t, summary.BrokenSinceMs, observed.BrokenSinceMs)
	require.Equal(t, entity.ProjectStateSourceFact, observed.StateSource)

	request.ID, request.URI = 101, "git://"+queue+"/green"
	request.State, request.TerminalBuildID = entity.RequestStateAccepted, ""
	request.Version = 1
	require.NoError(t, store.GetRequestStore().Create(s.ctx, request))
	require.NoError(t, requestMaterializer.PersistLog(s.ctx, store, requestlog.NewRequestStateLog(request, entity.RequestOutcomeReasonUnknown)))
	request.State, request.TerminalBuildID = entity.RequestStateSucceeded, "build/101"
	require.NoError(t, store.GetRequestStore().Update(s.ctx, request, request.Version, request.Version+1))
	request.Version++
	completion := requestlog.NewRequestEventLog(request, entity.RequestEventProjectAnalysisCompleted, request.TerminalBuildID, nil)
	completion.TimestampMs = time.Now().UnixMilli()
	require.NoError(t, store.GetRequestLogStore().Create(s.ctx, completion))
	payload, err = stovepipemq.Marshal(&stovepipemq.ProjectTrack{QueueName: queue, RequestId: request.ID})
	require.NoError(t, err)
	require.NoError(t, publish.Message(entityqueue.WithQueueName(s.ctx, queue), registry, stovepipemq.TopicKeyProjectTrack, publish.MessageParams{
		Tenant: queue, ID: publish.IntentID(entity.FormatRequestID(request.ID), "projects"), Payload: payload, PartitionKey: queue,
	}))
	s.awaitProjectTracking(queue, request.ID, entity.ProjectTrackingPhaseFinalized)
	recovered, err := store.GetProjectSummaryStore().Get(s.ctx, summary.Project)
	require.NoError(t, err)
	require.Equal(t, request.ID, recovered.RequestID)
	require.Zero(t, recovered.Degree)
	require.Zero(t, recovered.BrokenSinceMs)
	require.Zero(t, recovered.FirstBrokenRequestID)
	entries, err := store.GetBrokenProjectStore().List(s.ctx, storage.BrokenProjectRange{Limit: 1})
	require.NoError(t, err)
	require.Empty(t, entries)
	green, err := store.GetProjectLogStore().Get(s.ctx, summary.Project, request.ID)
	require.NoError(t, err)
	require.Zero(t, green.Degree)
	require.Equal(t, summary.RequestID, green.FirstBrokenRequestID)
	require.Equal(t, summary.BrokenSinceMs, green.BrokenSinceMs)
	require.Equal(t, entity.ProjectStateSourceRepositoryGreen, green.StateSource)
}
