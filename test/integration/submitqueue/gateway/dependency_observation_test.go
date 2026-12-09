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

package gateway

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/uber-go/tally"
	pb "github.com/uber/submitqueue/api/submitqueue/gateway/protopb"
	entityqueue "github.com/uber/submitqueue/platform/base/messagequeue"
	"github.com/uber/submitqueue/platform/consumer"
	queueMySQL "github.com/uber/submitqueue/platform/extension/messagequeue/mysql"
	publishid "github.com/uber/submitqueue/platform/publish"
	shared "github.com/uber/submitqueue/submitqueue/core/dependencyobservation"
	sqmq "github.com/uber/submitqueue/submitqueue/core/messagequeue"
	"github.com/uber/submitqueue/submitqueue/core/topickey"
	"github.com/uber/submitqueue/submitqueue/entity"
	basestorage "github.com/uber/submitqueue/submitqueue/extension/storage"
	mysqlstorage "github.com/uber/submitqueue/submitqueue/gateway/extension/storage/mysql"
	orchrequest "github.com/uber/submitqueue/submitqueue/orchestrator/core/request"
	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func (s *GatewayIntegrationSuite) TestDependencyObservationQueueProjection() {
	t := s.T()
	const queueName = "test-queue"
	store, err := mysqlstorage.NewStorage(s.db, tally.NoopScope)
	require.NoError(t, err)
	bound, err := store.For(queueName)
	require.NoError(t, err)
	for _, summary := range []entity.RequestSummary{
		{Queue: queueName, RequestID: "8100", Version: 1, Status: entity.RequestStatusSpeculating, ReceivedAtMs: 1, Metadata: map[string]string{"batch_id": "7100", shared.AdmissionVersionMetadata: "4"}},
		{Queue: queueName, RequestID: "8101", Version: 1, Status: entity.RequestStatusLanding, ReceivedAtMs: 1, Metadata: map[string]string{"batch_id": "7101"}},
	} {
		require.NoError(t, bound.GetRequestSummaryStore().Create(s.ctx, summary))
	}
	var sourceTables int
	require.NoError(t, s.db.QueryRowContext(s.ctx, `SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=DATABASE() AND table_name IN ('batch','speculation_path_set')`).Scan(&sourceTables))
	assert.Zero(t, sourceTables, "a gateway-only database must serve the observation without orchestration tables or a running worker")
	queue, err := queueMySQL.NewQueue(queueMySQL.Params{DB: s.queueDB, Logger: zap.NewNop(), MetricsScope: tally.NoopScope, Tenants: []string{queueName}})
	require.NoError(t, err)
	defer queue.Close()
	observation := entity.BatchDependencies{Queue: queueName, BatchID: "7100", HeadState: entity.BatchStateSpeculating, HeadVersion: 4, PathSetVersion: 7, DependencyVersions: []entity.BatchDependencyVersion{{BatchID: "7101", Version: 2}}, State: entity.DependencyObservationWaiting, ObservedAtMs: time.Now().UnixMilli(), PathID: "passed-path", Dependencies: []entity.RequestDependency{{RequestID: "8101", BatchID: "7101", BatchState: entity.BatchStateLanding}}}
	publish := func(id string, value entity.BatchDependencies) {
		t.Helper()
		payload, err := sqmq.Marshal(&sqmq.Log{Queue: queueName, RequestId: "8100", Type: "event", Event: sqmq.DependencyObservationEvent, DependencyObservation: sqmq.BatchDependenciesToProto(value)})
		require.NoError(t, err)
		msg := entityqueue.NewMessage(publishid.IntentID("8100", id), payload, queueName, nil)
		msg.Tenant = queueName
		require.NoError(t, queue.Publisher().Publish(s.ctx, "log", msg))
	}
	request := &pb.GetRequestDependenciesRequest{Queue: queueName, Sqid: "8100"}
	before, err := s.client.GetRequestDependencies(s.ctx, request)
	require.NoError(t, err)
	assert.Equal(t, "unavailable", before.GetState())
	publish("dependency-wait", observation)
	s.pollDependencyState(t, request, "waiting")
	history, err := s.client.GetRequestHistoryByID(s.ctx, &pb.GetRequestHistoryByIDRequest{Queue: queueName, Sqid: "8100"})
	require.Equal(t, codes.NotFound, status.Code(err))
	assert.Nil(t, history)
	clear := shared.Clone(observation)
	clear.DependencyVersions[0].Version = 3
	clear.State = entity.DependencyObservationNotReported
	clear.PathID = ""
	clear.Dependencies = nil
	clear.ObservedAtMs = 1
	publish("dependency-old-clock-clear", clear)
	s.pollDependencyProjectionVersion(t, bound.GetBatchDependencyProjectionStore(), "7100", 3)
	response, err := s.client.GetRequestDependencies(s.ctx, request)
	require.NoError(t, err)
	assert.Equal(t, "unavailable", response.GetState())
	assert.Empty(t, response.GetDependencies())
	late := shared.Clone(observation)
	late.ObservedAtMs = time.Now().UnixMilli()
	publish("dependency-late-worker", late)
	barrier := shared.Clone(clear)
	barrier.ObservedAtMs = time.Now().UnixMilli()
	barrier.PathSetVersion++
	publish("dependency-clear-barrier", barrier)
	tickerBarrier := time.NewTicker(persistPollInterval)
	for {
		projected, err := bound.GetBatchDependencyProjectionStore().Get(s.ctx, "7100")
		if err == nil && projected.Observation.PathSetVersion == barrier.PathSetVersion {
			assert.Equal(t, entity.DependencyObservationNotReported, projected.Observation.State)
			break
		}
		<-tickerBarrier.C
	}
	tickerBarrier.Stop()
	registry, err := consumer.NewTopicRegistry([]consumer.TopicConfig{{Key: topickey.TopicKeyLog, Name: "log", Queue: queue}})
	require.NoError(t, err)
	statusLog := entity.NewRequestStatusLog(queueName, "8100", entity.RequestStatusLanding, 0, "", map[string]string{"batch_id": "7100"})
	require.NoError(t, orchrequest.PublishLog(entityqueue.WithQueueName(s.ctx, queueName), registry, statusLog, "8100", "after-late-worker"))
	ticker := time.NewTicker(persistPollInterval)
	defer ticker.Stop()
	for {
		summary, err := s.client.GetRequestSummaryByID(s.ctx, &pb.GetRequestSummaryByIDRequest{Queue: queueName, Sqid: "8100"})
		require.NoError(t, err)
		if summary.GetRequest().GetStatus() == "landing" {
			break
		}
		<-ticker.C
	}
	retained, err := bound.GetBatchDependencyProjectionStore().Get(s.ctx, "7100")
	require.NoError(t, err)
	assert.Equal(t, int32(3), retained.Observation.DependencyVersions[0].Version)
	assert.Equal(t, entity.DependencyObservationNotReported, retained.Observation.State)
}

func (s *GatewayIntegrationSuite) pollDependencyState(t *testing.T, request *pb.GetRequestDependenciesRequest, state string) {
	t.Helper()
	ticker := time.NewTicker(persistPollInterval)
	defer ticker.Stop()
	for {
		response, err := s.client.GetRequestDependencies(s.ctx, request)
		require.NoError(t, err)
		if response.GetState() == state {
			if state == "waiting" {
				require.Len(t, response.GetDependencies(), 1)
				assert.Equal(t, "8101", response.GetDependencies()[0].GetSqid())
			}
			return
		}
		<-ticker.C
	}
}

func (s *GatewayIntegrationSuite) pollDependencyProjectionVersion(t *testing.T, store basestorage.BatchDependencyProjectionStore, batchID string, version int32) {
	t.Helper()
	ticker := time.NewTicker(persistPollInterval)
	defer ticker.Stop()
	for {
		projection, err := store.Get(s.ctx, batchID)
		if err == nil && len(projection.Observation.DependencyVersions) == 1 && projection.Observation.DependencyVersions[0].Version == version {
			return
		}
		<-ticker.C
	}
}

func (s *GatewayIntegrationSuite) TestDependencyProjectionOutageDoesNotBlockPrimaryLog() {
	t := s.T()
	const q = "test-queue"
	const parent = "8200"
	store, err := mysqlstorage.NewStorage(s.db, tally.NoopScope)
	require.NoError(t, err)
	bound, err := store.For(q)
	require.NoError(t, err)
	require.NoError(t, bound.GetRequestSummaryStore().Create(s.ctx, entity.RequestSummary{Queue: q, RequestID: parent, Version: 1, Status: entity.RequestStatusAccepted, ReceivedAtMs: 1, Metadata: map[string]string{}}))
	queue, err := queueMySQL.NewQueue(queueMySQL.Params{DB: s.queueDB, Logger: zap.NewNop(), MetricsScope: tally.NoopScope, Tenants: []string{q}})
	require.NoError(t, err)
	defer queue.Close()
	_, err = s.db.ExecContext(s.ctx, `RENAME TABLE batch_dependency_projection TO dependency_projection_outage`)
	require.NoError(t, err)
	restored := false
	defer func() {
		if !restored {
			_, err := s.db.ExecContext(s.ctx, `RENAME TABLE dependency_projection_outage TO batch_dependency_projection`)
			require.NoError(t, err)
		}
	}()
	observation := entity.BatchDependencies{Queue: q, BatchID: "7200", HeadState: entity.BatchStateSpeculating, HeadVersion: 4, PathSetVersion: 7, State: entity.DependencyObservationNotReported, ObservedAtMs: time.Now().UnixMilli()}
	payload, err := sqmq.Marshal(&sqmq.Log{Queue: q, RequestId: parent, Type: "event", Event: sqmq.DependencyObservationEvent, DependencyObservation: sqmq.BatchDependenciesToProto(observation)})
	require.NoError(t, err)
	msg := entityqueue.NewMessage(publishid.IntentID(parent, "projection-outage"), payload, "projection-outage", nil)
	msg.Tenant = q
	require.NoError(t, queue.Publisher().Publish(s.ctx, "log", msg))
	ticker := time.NewTicker(persistPollInterval)
	defer ticker.Stop()
	for {
		var retries int
		err := s.queueDB.QueryRowContext(s.ctx, `SELECT COALESCE(MAX(retry_count),0) FROM queue_delivery_state WHERE tenant=? AND topic='log' AND partition_key=? AND consumer_group='gateway-dependency-observation'`, q, msg.PartitionKey).Scan(&retries)
		require.NoError(t, err)
		if retries > 0 {
			break
		}
		<-ticker.C
	}
	registry, err := consumer.NewTopicRegistry([]consumer.TopicConfig{{Key: topickey.TopicKeyLog, Name: "log", Queue: queue}})
	require.NoError(t, err)
	log := entity.NewRequestStatusLog(q, parent, entity.RequestStatusStarted, 1, "", nil)
	require.NoError(t, orchrequest.PublishLog(entityqueue.WithQueueName(s.ctx, q), registry, log, msg.PartitionKey, "while-projection-down"))
	for {
		response, err := s.client.GetRequestSummaryByID(s.ctx, &pb.GetRequestSummaryByIDRequest{Queue: q, Sqid: parent})
		require.NoError(t, err)
		if response.GetRequest().GetStatus() == "started" {
			break
		}
		<-ticker.C
	}
	var primaryOffset, observationOffset uint64
	require.NoError(t, s.queueDB.QueryRowContext(s.ctx, `SELECT COALESCE(MAX(offset_acked),0) FROM queue_offsets WHERE tenant=? AND topic='log' AND partition_key=? AND consumer_group='gateway-log'`, q, msg.PartitionKey).Scan(&primaryOffset))
	require.NoError(t, s.queueDB.QueryRowContext(s.ctx, `SELECT COALESCE(MAX(offset_acked),0) FROM queue_offsets WHERE tenant=? AND topic='log' AND partition_key=? AND consumer_group='gateway-dependency-observation'`, q, msg.PartitionKey).Scan(&observationOffset))
	assert.Greater(t, primaryOffset, observationOffset)
	_, err = s.db.ExecContext(s.ctx, `RENAME TABLE dependency_projection_outage TO batch_dependency_projection`)
	require.NoError(t, err)
	restored = true
	for {
		projection, err := bound.GetBatchDependencyProjectionStore().Get(s.ctx, observation.BatchID)
		if err == nil {
			assert.Equal(t, observation, projection.Observation)
			break
		}
		<-ticker.C
	}
	history, err := s.client.GetRequestHistoryByID(s.ctx, &pb.GetRequestHistoryByIDRequest{Queue: q, Sqid: parent})
	require.NoError(t, err)
	require.Len(t, history.GetEvents(), 1)
	assert.Equal(t, "started", history.GetEvents()[0].GetStatus())
}
