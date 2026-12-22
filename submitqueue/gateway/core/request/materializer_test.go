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

package request

import (
	"cmp"
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	basehook "github.com/uber/submitqueue/api/base/hook"
	entityqueue "github.com/uber/submitqueue/platform/base/messagequeue"
	"github.com/uber/submitqueue/platform/consumer"
	queuemock "github.com/uber/submitqueue/platform/extension/messagequeue/mock"
	"github.com/uber/submitqueue/submitqueue/core/hookevent"
	"github.com/uber/submitqueue/submitqueue/entity"
	"github.com/uber/submitqueue/submitqueue/extension/storage"
	"go.uber.org/mock/gomock"
)

func TestMaterializer_PersistLog(t *testing.T) {
	base := testRequestSummary()
	log := entity.RequestLog{Queue: base.Queue, RequestID: base.RequestID, TimestampMs: 20, Type: entity.RequestLogTypeStatus, Status: entity.RequestStatusLanded, RequestVersion: 2, Metadata: map[string]string{"build_id": "b/7"}}

	t.Run("winning log updates the authoritative summary", func(t *testing.T) {
		f := newMaterializerReceiptFixture(gomock.NewController(t))
		f.logs.EXPECT().Insert(gomock.Any(), log).Return(nil)
		f.summaries.EXPECT().Get(gomock.Any(), base.RequestID).Return(base, nil)
		f.summaries.EXPECT().Update(gomock.Any(), gomock.Any(), int32(1), int32(2)).DoAndReturn(func(_ context.Context, updated entity.RequestSummary, _, _ int32) error {
			want := base
			want.Status, want.RequestVersion, want.StatusTimestampMs = log.Status, log.RequestVersion, log.TimestampMs
			want.Metadata = log.Metadata
			assert.Equal(t, want, updated)
			updated.Metadata["build_id"] = "other"
			return nil
		})
		f.expectURIMappings(base, nil)
		f.receipts.EXPECT().Create(gomock.Any(), receiptFromTestSummary(base)).Return(nil)
		require.NoError(t, f.materializer.PersistLog(context.Background(), log))
		assert.Equal(t, "b/7", log.Metadata["build_id"])
		assert.Equal(t, testRequestSummary(), base)
	})

	t.Run("CAS conflict reloads the concurrent winner", func(t *testing.T) {
		f := newMaterializerReceiptFixture(gomock.NewController(t))
		advanced := base
		advanced.Status, advanced.RequestVersion, advanced.StatusTimestampMs, advanced.Version = entity.RequestStatusError, 3, 30, 2
		gomock.InOrder(
			f.logs.EXPECT().Insert(gomock.Any(), log).Return(nil),
			f.summaries.EXPECT().Get(gomock.Any(), base.RequestID).Return(base, nil),
			f.summaries.EXPECT().Update(gomock.Any(), gomock.Any(), int32(1), int32(2)).Return(storage.ErrVersionMismatch),
			f.summaries.EXPECT().Get(gomock.Any(), base.RequestID).Return(advanced, nil),
			f.expectURIMappings(advanced, nil),
			f.receipts.EXPECT().Create(gomock.Any(), receiptFromTestSummary(advanced)).Return(nil),
		)
		require.NoError(t, f.materializer.PersistLog(context.Background(), log))
	})
}

func TestMaterializer_RecordsLifecycleMetrics(t *testing.T) {
	const first = "phab://review.example.com/D1/1"
	const second = "phab://review.example.com/D2/1"
	const third = "phab://review.example.com/D3/1"
	withURIs := func(summary entity.RequestSummary, uris ...string) entity.RequestSummary {
		summary.ChangeURIs = uris
		return summary
	}
	started := testRequestSummary()
	started.Status, started.RequestVersion, started.StatusTimestampMs = entity.RequestStatusStarted, 1, 15
	landed := started
	landed.Status, landed.RequestVersion, landed.StatusTimestampMs = entity.RequestStatusLanded, 2, 20
	unreceived := started
	unreceived.ReceivedAtMs = 0
	statusLog := func(status entity.RequestStatus, version int32, timestampMs int64) entity.RequestLog {
		return entity.RequestLog{Queue: "q", RequestID: "1", Type: entity.RequestLogTypeStatus, Status: status, RequestVersion: version, TimestampMs: timestampMs}
	}
	errorLog := func(metadata map[string]string) entity.RequestLog {
		log := statusLog(entity.RequestStatusError, 2, 20)
		log.Metadata = metadata
		return log
	}

	cancelledLog := statusLog(entity.RequestStatusCancelled, 2, 20)
	cancelledLog.Metadata = map[string]string{entity.RequestLogMetadataKeyFailureCategory: string(entity.FailureCategoryDuplicate)}

	tests := []struct {
		name           string
		before         entity.RequestSummary
		log            entity.RequestLog
		wantUpdate     bool
		wantCounters   map[string]int64
		wantHistograms []string
	}{
		{
			name:       "accepting a single change counts one change",
			before:     withURIs(testRequestSummary(), first),
			log:        statusLog(entity.RequestStatusAccepted, 0, 20),
			wantUpdate: true,
			wantCounters: map[string]int64{
				"request_lifecycle.accepted+queue=q":         1,
				"request_lifecycle.accepted_changes+queue=q": 1,
			},
		},
		{
			name:       "accepting a stack of three counts three changes",
			before:     withURIs(testRequestSummary(), first, second, third),
			log:        statusLog(entity.RequestStatusAccepted, 0, 20),
			wantUpdate: true,
			wantCounters: map[string]int64{
				"request_lifecycle.accepted+queue=q":         1,
				"request_lifecycle.accepted_changes+queue=q": 3,
			},
		},
		{
			name:       "a later status overtaking the accepted log still counts acceptance once",
			before:     withURIs(testRequestSummary(), first, second, third),
			log:        statusLog(entity.RequestStatusStarted, 1, 20),
			wantUpdate: true,
			wantCounters: map[string]int64{
				"request_lifecycle.accepted+queue=q":         1,
				"request_lifecycle.accepted_changes+queue=q": 3,
			},
		},
		{
			name:       "a terminal status arriving while accepting counts acceptance and finish once",
			before:     testRequestSummary(),
			log:        statusLog(entity.RequestStatusLanded, 2, 20),
			wantUpdate: true,
			wantCounters: map[string]int64{
				"request_lifecycle.accepted+queue=q":                                               1,
				"request_lifecycle.accepted_changes+queue=q":                                       2,
				"request_lifecycle.terminated+from_status=accepting,queue=q,status=landed":         1,
				"request_lifecycle.terminated_changes+from_status=accepting,queue=q,status=landed": 2,
			},
			wantHistograms: []string{"request_lifecycle.end_to_end_latency+queue=q,status=landed"},
		},
		{
			name:       "terminal log finishes the request and records its land time",
			before:     started,
			log:        statusLog(entity.RequestStatusLanded, 2, 20),
			wantUpdate: true,
			wantCounters: map[string]int64{
				"request_lifecycle.terminated+from_status=started,queue=q,status=landed":         1,
				"request_lifecycle.terminated_changes+from_status=started,queue=q,status=landed": 2,
			},
			wantHistograms: []string{"request_lifecycle.end_to_end_latency+queue=q,status=landed"},
		},
		{
			name:       "missing receipt time counts the finish and its changes without a land time",
			before:     unreceived,
			log:        errorLog(map[string]string{entity.RequestLogMetadataKeyFailureCategory: string(entity.FailureCategoryBuildFailed)}),
			wantUpdate: true,
			wantCounters: map[string]int64{
				"request_lifecycle.terminated+failure_category=build_failed,from_status=started,queue=q,status=error":         1,
				"request_lifecycle.terminated_changes+failure_category=build_failed,from_status=started,queue=q,status=error": 2,
			},
		},
		{
			name:       "error without a category omits the category tag",
			before:     withURIs(started, first),
			log:        errorLog(nil),
			wantUpdate: true,
			wantCounters: map[string]int64{
				"request_lifecycle.terminated+from_status=started,queue=q,status=error":         1,
				"request_lifecycle.terminated_changes+from_status=started,queue=q,status=error": 1,
			},
			wantHistograms: []string{"request_lifecycle.end_to_end_latency+queue=q,status=error"},
		},
		{
			name:       "cancelled has no failure category even when the log carries one",
			before:     withURIs(started, first, second, third),
			log:        cancelledLog,
			wantUpdate: true,
			wantCounters: map[string]int64{
				"request_lifecycle.terminated+from_status=started,queue=q,status=cancelled":         1,
				"request_lifecycle.terminated_changes+from_status=started,queue=q,status=cancelled": 3,
			},
			wantHistograms: []string{"request_lifecycle.end_to_end_latency+queue=q,status=cancelled"},
		},
		{
			name:       "re-published terminal log with a newer timestamp rewrites the summary without counting again",
			before:     landed,
			log:        statusLog(entity.RequestStatusLanded, 2, 30),
			wantUpdate: true,
		},
		{
			name:   "identical terminal redelivery leaves the summary and the metrics alone",
			before: landed,
			log:    statusLog(entity.RequestStatusLanded, 2, 20),
		},
		{
			name:       "cancelling is not a finished status",
			before:     started,
			log:        statusLog(entity.RequestStatusCancelling, 0, 20),
			wantUpdate: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newMaterializerReceiptFixture(gomock.NewController(t))
			f.logs.EXPECT().Insert(gomock.Any(), tt.log).Return(nil)
			f.summaries.EXPECT().Get(gomock.Any(), tt.before.RequestID).Return(tt.before, nil)
			if tt.wantUpdate {
				f.summaries.EXPECT().Update(gomock.Any(), gomock.Any(), tt.before.Version, tt.before.Version+1).Return(nil)
			}
			f.uris.EXPECT().Create(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
			f.receipts.EXPECT().Create(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
			f.logs.EXPECT().List(gomock.Any(), gomock.Any()).Return(nil, storage.ErrNotFound).AnyTimes()

			require.NoError(t, f.materializer.PersistLog(context.Background(), tt.log))

			snapshot := f.metrics.Snapshot()
			counters := map[string]int64{}
			for key, counter := range snapshot.Counters() {
				counters[key] = counter.Value()
			}
			if tt.wantCounters == nil {
				tt.wantCounters = map[string]int64{}
			}
			assert.Equal(t, tt.wantCounters, counters)
			histograms := []string{}
			for key := range snapshot.Histograms() {
				histograms = append(histograms, key)
			}
			assert.ElementsMatch(t, tt.wantHistograms, histograms)
		})
	}
}

func TestMaterializer_RecordsAcceptanceButNoChangesForEmptyMetricsInput(t *testing.T) {
	f := newMaterializerReceiptFixture(gomock.NewController(t))
	before := entity.RequestSummary{Queue: "q", Status: entity.RequestStatusAccepting}
	after := before
	after.Status = entity.RequestStatusAccepted
	f.materializer.recordLifecycleTransition(before, after)
	counters := f.metrics.Snapshot().Counters()
	require.Len(t, counters, 1)
	require.Contains(t, counters, "request_lifecycle.accepted+queue=q")
	require.EqualValues(t, 1, counters["request_lifecycle.accepted+queue=q"].Value())
}

func TestMaterializer_VersionMismatchRetryCountsLifecycleOnce(t *testing.T) {
	started := testRequestSummary()
	started.Status, started.RequestVersion, started.StatusTimestampMs = entity.RequestStatusStarted, 1, 15
	log := entity.RequestLog{Queue: "q", RequestID: "1", Type: entity.RequestLogTypeStatus, Status: entity.RequestStatusLanded, RequestVersion: 2, TimestampMs: 20}

	f := newMaterializerReceiptFixture(gomock.NewController(t))
	f.logs.EXPECT().Insert(gomock.Any(), log).Return(nil)
	gomock.InOrder(
		f.summaries.EXPECT().Get(gomock.Any(), started.RequestID).Return(started, nil),
		f.summaries.EXPECT().Update(gomock.Any(), gomock.Any(), started.Version, started.Version+1).Return(storage.ErrVersionMismatch),
		f.summaries.EXPECT().Get(gomock.Any(), started.RequestID).Return(started, nil),
		f.summaries.EXPECT().Update(gomock.Any(), gomock.Any(), started.Version, started.Version+1).Return(nil),
	)
	f.uris.EXPECT().Create(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	f.receipts.EXPECT().Create(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()

	require.NoError(t, f.materializer.PersistLog(context.Background(), log))

	counters := map[string]int64{}
	for key, counter := range f.metrics.Snapshot().Counters() {
		counters[key] = counter.Value()
	}
	assert.Equal(t, map[string]int64{
		"request_lifecycle.terminated+from_status=started,queue=q,status=landed":         1,
		"request_lifecycle.terminated_changes+from_status=started,queue=q,status=landed": 2,
	}, counters)
}

func TestMaterializer_KeepsFinishedDetails(t *testing.T) {
	failed := testRequestSummary()
	failed.Status, failed.RequestVersion, failed.StatusTimestampMs, failed.Version = entity.RequestStatusError, 2, 20, 4
	failed.LastError, failed.Metadata = "build failed", map[string]string{"batch_id": "b1"}
	started := testRequestSummary()
	started.Status, started.RequestVersion, started.StatusTimestampMs, started.Version = entity.RequestStatusStarted, 1, 15, 3
	failedByResend := failed
	failedByResend.StatusTimestampMs, failedByResend.LastError, failedByResend.Metadata = 30, "", map[string]string{}
	resend := entity.RequestLog{Queue: "q", RequestID: "1", Type: entity.RequestLogTypeStatus, Status: entity.RequestStatusError, RequestVersion: 2, TimestampMs: 30, LastError: "dead lettered", Metadata: map[string]string{"batch_id": "b9", "dlq.failure_count": "3", "resent": "true"}}
	bareResend := resend
	bareResend.LastError, bareResend.Metadata = "", map[string]string{"resent": "true"}
	original := entity.RequestLog{Queue: "q", RequestID: "1", Type: entity.RequestLogTypeStatus, Status: entity.RequestStatusError, RequestVersion: 2, TimestampMs: 20, LastError: "build failed", Metadata: map[string]string{"batch_id": "b1"}}
	laterVersion := original
	laterVersion.RequestVersion, laterVersion.TimestampMs, laterVersion.LastError, laterVersion.Metadata = 3, 40, "land failed", map[string]string{"batch_id": "b2"}

	tests := []struct {
		name          string
		before        entity.RequestSummary
		log           entity.RequestLog
		wantUpdate    bool
		wantLastError string
		wantMetadata  map[string]string
	}{
		{
			name:          "a resend after the original keeps its details and only fills what they lack",
			before:        failed,
			log:           resend,
			wantUpdate:    true,
			wantLastError: "build failed",
			wantMetadata:  map[string]string{"batch_id": "b1", "dlq.failure_count": "3"},
		},
		{
			name:          "a resend without details after the original keeps them",
			before:        failed,
			log:           bareResend,
			wantUpdate:    true,
			wantLastError: "build failed",
			wantMetadata:  map[string]string{"batch_id": "b1"},
		},
		{
			name:          "a resend whose original never arrived records its details without the resent marker",
			before:        started,
			log:           resend,
			wantUpdate:    true,
			wantLastError: "dead lettered",
			wantMetadata:  map[string]string{"batch_id": "b9", "dlq.failure_count": "3"},
		},
		{
			name:          "the original after a bare resend fills the missing reason despite its older timestamp",
			before:        failedByResend,
			log:           original,
			wantUpdate:    true,
			wantLastError: "build failed",
			wantMetadata:  map[string]string{"batch_id": "b1"},
		},
		{
			name:   "a redelivered original changes nothing",
			before: failed,
			log:    original,
		},
		{
			name:          "a later finished version replaces the details",
			before:        failed,
			log:           laterVersion,
			wantUpdate:    true,
			wantLastError: "land failed",
			wantMetadata:  map[string]string{"batch_id": "b2"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newMaterializerReceiptFixture(gomock.NewController(t))
			f.logs.EXPECT().Insert(gomock.Any(), tt.log).Return(nil)
			f.summaries.EXPECT().Get(gomock.Any(), tt.before.RequestID).Return(tt.before, nil)
			var got entity.RequestSummary
			if tt.wantUpdate {
				f.summaries.EXPECT().Update(gomock.Any(), gomock.Any(), tt.before.Version, tt.before.Version+1).DoAndReturn(func(_ context.Context, updated entity.RequestSummary, _, _ int32) error {
					got = updated
					return nil
				})
			}
			f.uris.EXPECT().Create(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
			f.receipts.EXPECT().Create(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
			f.logs.EXPECT().List(gomock.Any(), gomock.Any()).Return(nil, storage.ErrNotFound).AnyTimes()

			require.NoError(t, f.materializer.PersistLog(context.Background(), tt.log))

			if tt.wantUpdate {
				assert.Equal(t, tt.wantLastError, got.LastError)
				assert.Equal(t, tt.wantMetadata, got.Metadata)
			}
		})
	}
}

func TestMaterializer_RepublishesTheSameFailedPayload(t *testing.T) {
	failed := testRequestSummary()
	failed.Status, failed.RequestVersion, failed.StatusTimestampMs, failed.Version = entity.RequestStatusError, 2, 20, 4
	failed.LastError = "no build passed"
	failed.Metadata = map[string]string{entity.RequestLogMetadataKeyFailureCategory: string(entity.FailureCategoryBuildFailed), "batch_id": "b1"}
	statusLog := func(timestampMs int64, lastError string, metadata map[string]string) entity.RequestLog {
		return entity.RequestLog{Queue: "q", RequestID: "1", Type: entity.RequestLogTypeStatus, Status: entity.RequestStatusError, RequestVersion: 2, TimestampMs: timestampMs, LastError: lastError, Metadata: metadata}
	}

	tests := []struct {
		name       string
		log        entity.RequestLog
		wantUpdate bool
	}{
		{name: "a resend", log: statusLog(30, "", map[string]string{"resent": "true"}), wantUpdate: true},
		{name: "a redelivered original", log: statusLog(20, failed.LastError, failed.Metadata)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			var messages []entityqueue.Message
			registry := newHookRegistry(t, ctrl, func(msg entityqueue.Message) error {
				messages = append(messages, msg)
				return nil
			})
			f := newMaterializerReceiptFixture(ctrl, WithHookPublishing(registry))
			f.logs.EXPECT().Insert(gomock.Any(), tt.log).Return(nil)
			f.summaries.EXPECT().Get(gomock.Any(), failed.RequestID).Return(failed, nil)
			if tt.wantUpdate {
				f.summaries.EXPECT().Update(gomock.Any(), gomock.Any(), failed.Version, failed.Version+1).Return(nil)
			}
			f.uris.EXPECT().Create(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
			f.receipts.EXPECT().Create(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
			f.logs.EXPECT().List(gomock.Any(), gomock.Any()).Return(nil, storage.ErrNotFound).AnyTimes()

			require.NoError(t, f.materializer.PersistLog(context.Background(), tt.log))

			want := hookevent.NewRequestFinished(failed)
			require.Len(t, messages, len(want))
			for i, msg := range messages {
				event := &basehook.HookEvent{}
				require.NoError(t, basehook.Unmarshal(msg.Payload, event))
				assert.Equal(t, want[i].GetId(), event.GetId())
				assert.Equal(t, want[i].GetPayload().AsMap(), event.GetPayload().AsMap())
			}
		})
	}
}

func TestMaterializer_PublishesRequestHookEvents(t *testing.T) {
	accepting := testRequestSummary()
	accepted := accepting
	accepted.Status, accepted.StatusTimestampMs, accepted.Version = entity.RequestStatusAccepted, 15, 2
	started := accepted
	started.Status, started.RequestVersion, started.StatusTimestampMs, started.Version = entity.RequestStatusStarted, 1, 16, 3
	landed := started
	landed.Status, landed.RequestVersion, landed.StatusTimestampMs, landed.Version = entity.RequestStatusLanded, 2, 20, 4
	validating := started
	validating.Status, validating.StatusTimestampMs, validating.Version = entity.RequestStatusValidating, 17, 4
	batched := validating
	batched.Status, batched.StatusTimestampMs, batched.Version = entity.RequestStatusBatched, 19, 5
	statusLog := func(status entity.RequestStatus, version int32, timestampMs int64) entity.RequestLog {
		return entity.RequestLog{Queue: "q", RequestID: "1", Type: entity.RequestLogTypeStatus, Status: status, RequestVersion: version, TimestampMs: timestampMs}
	}
	type published struct {
		eventType hookevent.Type
		version   int32
		changeURI string
	}
	perChange := func(eventType hookevent.Type, version int32) []published {
		return []published{{eventType, version, "phab://review.example.com/D1/1"}, {eventType, version, "phab://review.example.com/D2/2"}}
	}

	tests := []struct {
		name          string
		before        entity.RequestSummary
		log           entity.RequestLog
		wantUpdate    bool
		wantPublished []published
	}{
		{
			name:          "accepted log announces the receipt for every change",
			before:        accepting,
			log:           statusLog(entity.RequestStatusAccepted, 0, 15),
			wantUpdate:    true,
			wantPublished: perChange(hookevent.TypeRequestReceived, 0),
		},
		{
			name:          "a later status standing in for a lost accepted log still announces the receipt",
			before:        accepting,
			log:           statusLog(entity.RequestStatusStarted, 1, 16),
			wantUpdate:    true,
			wantPublished: perChange(hookevent.TypeRequestReceived, 0),
		},
		{
			name:          "landed log announces the finish",
			before:        started,
			log:           statusLog(entity.RequestStatusLanded, 2, 20),
			wantUpdate:    true,
			wantPublished: perChange(hookevent.TypeRequestLanded, 2),
		},
		{
			name:          "failure before the pipeline saved the request announces every receipt, then every finish",
			before:        accepting,
			log:           statusLog(entity.RequestStatusError, 0, 20),
			wantUpdate:    true,
			wantPublished: append(perChange(hookevent.TypeRequestReceived, 0), perChange(hookevent.TypeRequestFailed, 0)...),
		},
		{
			name:          "a later finished version announces again",
			before:        landed,
			log:           statusLog(entity.RequestStatusError, 3, 30),
			wantUpdate:    true,
			wantPublished: perChange(hookevent.TypeRequestFailed, 3),
		},
		{
			name:          "a redelivered finished log announces the finish again, repairing a failed publish",
			before:        landed,
			log:           statusLog(entity.RequestStatusLanded, 2, 20),
			wantPublished: perChange(hookevent.TypeRequestLanded, 2),
		},
		{
			name:          "a resent finished log announces the finish again",
			before:        landed,
			log:           statusLog(entity.RequestStatusLanded, 2, 30),
			wantUpdate:    true,
			wantPublished: perChange(hookevent.TypeRequestLanded, 2),
		},
		{
			name:          "cancelled",
			before:        started,
			log:           statusLog(entity.RequestStatusCancelled, 2, 20),
			wantUpdate:    true,
			wantPublished: perChange(hookevent.TypeRequestCancelled, 2),
		},
		{
			name:       "an unfinished status after the receipt has no event",
			before:     accepted,
			log:        statusLog(entity.RequestStatusStarted, 1, 16),
			wantUpdate: true,
		},
		{
			name:          "a move to a pipeline status announces it",
			before:        started,
			log:           statusLog(entity.RequestStatusValidating, 1, 17),
			wantUpdate:    true,
			wantPublished: perChange(hookevent.TypeRequestStatusChanged, 0),
		},
		{
			name:          "a log restating the pipeline status announces it again, repairing a failed publish",
			before:        validating,
			log:           statusLog(entity.RequestStatusValidating, 1, 18),
			wantUpdate:    true,
			wantPublished: perChange(hookevent.TypeRequestStatusChanged, 0),
		},
		{
			name:   "a pipeline status a newer one superseded has no event",
			before: batched,
			log:    statusLog(entity.RequestStatusValidating, 1, 17),
		},
		{
			name:          "a pipeline status standing in for a lost receipt announces the receipt, then the move",
			before:        accepting,
			log:           statusLog(entity.RequestStatusBatching, 1, 17),
			wantUpdate:    true,
			wantPublished: append(perChange(hookevent.TypeRequestReceived, 0), perChange(hookevent.TypeRequestStatusChanged, 0)...),
		},
		{
			name:   "a stale log after the finish has no event",
			before: landed,
			log:    statusLog(entity.RequestStatusStarted, 1, 16),
		},
		{
			name:   "a lower finished version after the finish has no event",
			before: landed,
			log:    statusLog(entity.RequestStatusError, 1, 40),
		},
		{
			name:   "a redelivered accepted log has no event, even if its first publish failed",
			before: accepted,
			log:    statusLog(entity.RequestStatusAccepted, 0, 15),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			var messages []entityqueue.Message
			registry := newHookRegistry(t, ctrl, func(msg entityqueue.Message) error {
				messages = append(messages, msg)
				return nil
			})
			f := newMaterializerReceiptFixture(ctrl, WithHookPublishing(registry))
			f.logs.EXPECT().Insert(gomock.Any(), tt.log).Return(nil)
			f.summaries.EXPECT().Get(gomock.Any(), tt.before.RequestID).Return(tt.before, nil)
			if tt.wantUpdate {
				f.summaries.EXPECT().Update(gomock.Any(), gomock.Any(), tt.before.Version, tt.before.Version+1).Return(nil)
			}
			f.uris.EXPECT().Create(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
			f.receipts.EXPECT().Create(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
			f.logs.EXPECT().List(gomock.Any(), gomock.Any()).Return(nil, storage.ErrNotFound).AnyTimes()

			require.NoError(t, f.materializer.PersistLog(context.Background(), tt.log))

			got := []published{}
			for _, msg := range messages {
				event := &basehook.HookEvent{}
				require.NoError(t, basehook.Unmarshal(msg.Payload, event))
				assert.Equal(t, event.GetId(), msg.ID, "the event id is the queue dedupe key")
				assert.Equal(t, tt.before.RequestID, msg.PartitionKey)
				assert.Equal(t, tt.before.Queue, msg.Tenant)
				got = append(got, published{hookevent.Type(event.GetType()), event.GetVersion(), event.GetPayload().GetFields()["change_uri"].GetStringValue()})
			}
			if tt.wantPublished == nil {
				tt.wantPublished = []published{}
			}
			assert.Equal(t, tt.wantPublished, got)
		})
	}
}

func TestMaterializer_RecordsTheStageFromHistory(t *testing.T) {
	started := testRequestSummary()
	started.Status, started.RequestVersion, started.StatusTimestampMs, started.Version = entity.RequestStatusStarted, 1, 16, 3
	statusLog := func(status entity.RequestStatus, timestampMs int64, metadata map[string]string) entity.RequestLog {
		return entity.RequestLog{Queue: "q", RequestID: "1", Type: entity.RequestLogTypeStatus, Status: status, RequestVersion: 2, TimestampMs: timestampMs, Metadata: metadata}
	}
	building := entity.RequestLog{Queue: "q", RequestID: "1", Type: entity.RequestLogTypeEvent, Event: entity.RequestEventBuilding, TimestampMs: 18}
	speculatingHistory := []entity.RequestLog{
		statusLog(entity.RequestStatusAccepted, 15, nil),
		statusLog(entity.RequestStatusStarted, 16, nil),
		statusLog(entity.RequestStatusSpeculating, 17, nil),
		building,
		statusLog(entity.RequestStatusCancelling, 19, nil),
	}
	cancelledInBatched := started
	cancelledInBatched.Status, cancelledInBatched.RequestVersion, cancelledInBatched.StatusTimestampMs = entity.RequestStatusCancelled, 2, 20
	cancelledInBatched.Metadata = map[string]string{entity.RequestLogMetadataKeyStage: "batched"}

	tests := []struct {
		name       string
		before     entity.RequestSummary
		log        entity.RequestLog
		history    []entity.RequestLog
		listErr    error
		wantStored string
		wantStage  string
		// wantLookupError expects the unreadable history to be counted.
		wantLookupError bool
	}{
		{
			name:       "a cancel records the last pipeline status",
			before:     started,
			log:        statusLog(entity.RequestStatusCancelled, 20, nil),
			history:    speculatingHistory,
			wantStored: "speculating",
			wantStage:  "speculating",
		},
		{
			name:       "a failure records the last pipeline status",
			before:     started,
			log:        statusLog(entity.RequestStatusError, 20, nil),
			history:    speculatingHistory,
			wantStored: "speculating",
			wantStage:  "speculating",
		},
		{
			name:    "a history without a pipeline status leaves the stage out",
			before:  started,
			log:     statusLog(entity.RequestStatusCancelled, 20, nil),
			history: []entity.RequestLog{statusLog(entity.RequestStatusAccepted, 15, nil), statusLog(entity.RequestStatusCancelling, 19, nil)},
		},
		{
			name:      "a resent finish keeps the recorded stage although a late log moved the history on",
			before:    cancelledInBatched,
			log:       statusLog(entity.RequestStatusCancelled, 21, nil),
			history:   speculatingHistory,
			wantStage: "batched",
		},
		{
			name:            "a history that cannot be read leaves the stage out rather than holding up the finish",
			before:          started,
			log:             statusLog(entity.RequestStatusCancelled, 20, nil),
			listErr:         errors.New("db down"),
			wantLookupError: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			var messages []entityqueue.Message
			registry := newHookRegistry(t, ctrl, func(msg entityqueue.Message) error {
				messages = append(messages, msg)
				return nil
			})
			f := newMaterializerReceiptFixture(ctrl, WithHookPublishing(registry))
			f.logs.EXPECT().Insert(gomock.Any(), tt.log).Return(nil)
			f.logs.EXPECT().List(gomock.Any(), tt.before.RequestID).Return(tt.history, tt.listErr).AnyTimes()
			f.summaries.EXPECT().Get(gomock.Any(), tt.before.RequestID).Return(tt.before, nil)
			var stored []entity.RequestSummary
			f.summaries.EXPECT().Update(gomock.Any(), gomock.Any(), tt.before.Version, tt.before.Version+1).
				DoAndReturn(func(_ context.Context, summary entity.RequestSummary, _, _ int32) error {
					stored = append(stored, summary)
					return nil
				}).MaxTimes(1)
			f.uris.EXPECT().Create(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
			f.receipts.EXPECT().Create(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()

			require.NoError(t, f.materializer.PersistLog(context.Background(), tt.log))
			_, counted := f.metrics.Snapshot().Counters()["request_hook.stage_lookup_errors+queue=q"]
			assert.Equal(t, tt.wantLookupError, counted)
			for _, summary := range stored {
				assert.Equal(t, cmp.Or(tt.wantStored, tt.wantStage), summary.Metadata[entity.RequestLogMetadataKeyStage])
			}
			require.Len(t, messages, len(tt.before.ChangeURIs))
			for _, msg := range messages {
				event := &basehook.HookEvent{}
				require.NoError(t, basehook.Unmarshal(msg.Payload, event))
				assert.Equal(t, tt.wantStage, event.GetPayload().GetFields()[hookevent.PayloadKeyStage].GetStringValue())
			}
		})
	}
}

func TestMaterializer_HookPublishFailures(t *testing.T) {
	accepting := testRequestSummary()
	started := accepting
	started.Status, started.RequestVersion, started.StatusTimestampMs, started.Version = entity.RequestStatusStarted, 1, 16, 3

	tests := []struct {
		name        string
		before      entity.RequestSummary
		log         entity.RequestLog
		wantErr     bool
		wantCounter string
		wantCount   int64
	}{
		{
			name:        "a failed receipt is counted but does not fail the log, which could not repeat it",
			before:      accepting,
			log:         entity.RequestLog{Queue: "q", RequestID: "1", Type: entity.RequestLogTypeStatus, Status: entity.RequestStatusAccepted, TimestampMs: 20},
			wantCounter: "request_hook.publish_errors+event_type=request.received,queue=q",
			wantCount:   2,
		},
		{
			name:        "a failed finish fails the log, whose redelivery announces it again",
			before:      started,
			log:         entity.RequestLog{Queue: "q", RequestID: "1", Type: entity.RequestLogTypeStatus, Status: entity.RequestStatusLanded, RequestVersion: 2, TimestampMs: 20},
			wantErr:     true,
			wantCounter: "request_hook.publish_errors+event_type=request.landed,queue=q",
			wantCount:   1,
		},
		{
			name:        "a failed status move fails the log, whose redelivery announces it again",
			before:      started,
			log:         entity.RequestLog{Queue: "q", RequestID: "1", Type: entity.RequestLogTypeStatus, Status: entity.RequestStatusBatching, RequestVersion: 1, TimestampMs: 20},
			wantErr:     true,
			wantCounter: "request_hook.publish_errors+event_type=request.status_changed,queue=q",
			wantCount:   1,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			publishErr := errors.New("queue unavailable")
			registry := newHookRegistry(t, ctrl, func(entityqueue.Message) error { return publishErr })
			f := newMaterializerReceiptFixture(ctrl, WithHookPublishing(registry))
			f.logs.EXPECT().Insert(gomock.Any(), tt.log).Return(nil)
			f.summaries.EXPECT().Get(gomock.Any(), tt.before.RequestID).Return(tt.before, nil)
			f.summaries.EXPECT().Update(gomock.Any(), gomock.Any(), tt.before.Version, tt.before.Version+1).Return(nil)
			f.uris.EXPECT().Create(gomock.Any(), gomock.Any()).Return(nil).Times(len(tt.before.ChangeURIs))
			f.receipts.EXPECT().Create(gomock.Any(), gomock.Any()).Return(nil)

			err := f.materializer.PersistLog(context.Background(), tt.log)

			if tt.wantErr {
				require.ErrorIs(t, err, publishErr)
			} else {
				require.NoError(t, err)
			}
			counter, ok := f.metrics.Snapshot().Counters()[tt.wantCounter]
			require.True(t, ok)
			assert.Equal(t, tt.wantCount, counter.Value())
		})
	}
}

func TestMaterializer_AnnouncesTheReceiptWhenAMappingWriteFails(t *testing.T) {
	accepting := testRequestSummary()
	accepted := entity.RequestLog{Queue: accepting.Queue, RequestID: accepting.RequestID, Type: entity.RequestLogTypeStatus, Status: entity.RequestStatusAccepted, TimestampMs: 20}
	writeErr := errors.New("storage unavailable")

	tests := []struct {
		name               string
		uriErr, receiptErr error
	}{
		{name: "change URI mapping", uriErr: writeErr},
		{name: "receipt mapping", receiptErr: writeErr},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			var published []string
			registry := newHookRegistry(t, ctrl, func(msg entityqueue.Message) error {
				published = append(published, msg.ID)
				return nil
			})
			f := newMaterializerReceiptFixture(ctrl, WithHookPublishing(registry))
			f.logs.EXPECT().Insert(gomock.Any(), accepted).Return(nil)
			f.summaries.EXPECT().Get(gomock.Any(), accepting.RequestID).Return(accepting, nil)
			f.summaries.EXPECT().Update(gomock.Any(), gomock.Any(), accepting.Version, accepting.Version+1).Return(nil)
			f.uris.EXPECT().Create(gomock.Any(), gomock.Any()).Return(tt.uriErr).MinTimes(1)
			if tt.uriErr == nil {
				f.receipts.EXPECT().Create(gomock.Any(), gomock.Any()).Return(tt.receiptErr)
			}

			require.ErrorIs(t, f.materializer.PersistLog(context.Background(), accepted), writeErr)

			received := accepting
			received.Status, received.StatusTimestampMs = entity.RequestStatusAccepted, accepted.TimestampMs
			want := []string{}
			for _, event := range hookevent.NewRequestReceived(received) {
				want = append(want, event.GetId())
			}
			assert.Equal(t, want, published, "the redelivery does not repeat the update that left accepting")
		})
	}
}

func TestMaterializer_PublishesTheWinningTransitionAcrossAVersionConflict(t *testing.T) {
	ctrl := gomock.NewController(t)
	var published []string
	registry := newHookRegistry(t, ctrl, func(msg entityqueue.Message) error {
		published = append(published, msg.ID)
		return nil
	})
	f := newMaterializerReceiptFixture(ctrl, WithHookPublishing(registry))
	current := testRequestSummary()
	concurrent := current
	concurrent.Status, concurrent.RequestVersion, concurrent.StatusTimestampMs, concurrent.Version = entity.RequestStatusStarted, 1, 15, 2
	log := entity.RequestLog{Queue: current.Queue, RequestID: current.RequestID, Type: entity.RequestLogTypeStatus, Status: entity.RequestStatusLanded, RequestVersion: 2, TimestampMs: 20}
	gomock.InOrder(
		f.logs.EXPECT().Insert(gomock.Any(), log).Return(nil),
		f.summaries.EXPECT().Get(gomock.Any(), current.RequestID).Return(current, nil),
		f.summaries.EXPECT().Update(gomock.Any(), gomock.Any(), int32(1), int32(2)).Return(storage.ErrVersionMismatch),
		f.summaries.EXPECT().Get(gomock.Any(), current.RequestID).Return(concurrent, nil),
		f.summaries.EXPECT().Update(gomock.Any(), gomock.Any(), int32(2), int32(3)).Return(nil),
	)
	f.uris.EXPECT().Create(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	f.receipts.EXPECT().Create(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()

	require.NoError(t, f.materializer.PersistLog(context.Background(), log))

	landed := concurrent
	landed.Status, landed.RequestVersion = entity.RequestStatusLanded, 2
	want := []string{}
	for _, event := range hookevent.NewRequestFinished(landed) {
		want = append(want, event.GetId())
	}
	assert.Equal(t, want, published, "the concurrent writer already announced the receipt; this update only finishes the request")
}

func TestWithHookPublishing(t *testing.T) {
	started := testRequestSummary()
	started.Status, started.RequestVersion, started.StatusTimestampMs, started.Version = entity.RequestStatusStarted, 1, 15, 2
	landed := entity.RequestLog{Queue: started.Queue, RequestID: started.RequestID, Type: entity.RequestLogTypeStatus, Status: entity.RequestStatusLanded, RequestVersion: 2, TimestampMs: 20}

	tests := []struct {
		name          string
		hookTopic     bool
		wantPublished int
	}{
		{name: "a registry with the hook topic publishes", hookTopic: true, wantPublished: len(started.ChangeURIs)},
		{name: "a registry without the hook topic has not opted in", hookTopic: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			published := 0
			registry := consumer.TopicRegistry{}
			if tt.hookTopic {
				registry = newHookRegistry(t, ctrl, func(entityqueue.Message) error {
					published++
					return nil
				})
			}
			f := newMaterializerReceiptFixture(ctrl, WithHookPublishing(registry))
			f.logs.EXPECT().Insert(gomock.Any(), landed).Return(nil)
			f.summaries.EXPECT().Get(gomock.Any(), started.RequestID).Return(started, nil)
			f.summaries.EXPECT().Update(gomock.Any(), gomock.Any(), started.Version, started.Version+1).Return(nil)
			f.uris.EXPECT().Create(gomock.Any(), gomock.Any()).Return(nil).Times(len(started.ChangeURIs))
			f.receipts.EXPECT().Create(gomock.Any(), gomock.Any()).Return(nil)

			require.NoError(t, f.materializer.PersistLog(context.Background(), landed))
			assert.Equal(t, tt.wantPublished, published)
		})
	}
}

// newHookRegistry binds the hook topic to a publisher that hands every message to publish.
func newHookRegistry(t *testing.T, ctrl *gomock.Controller, publish func(entityqueue.Message) error) consumer.TopicRegistry {
	publisher := queuemock.NewMockPublisher(ctrl)
	publisher.EXPECT().Publish(gomock.Any(), "hook", gomock.Any()).DoAndReturn(
		func(_ context.Context, _ string, msg entityqueue.Message) error { return publish(msg) },
	).AnyTimes()
	queue := queuemock.NewMockQueue(ctrl)
	queue.EXPECT().Publisher().Return(publisher).AnyTimes()
	registry, err := consumer.NewTopicRegistry([]consumer.TopicConfig{{Key: basehook.TopicKeyHook, Name: "hook", Queue: queue}})
	require.NoError(t, err)
	return registry
}

func TestMaterializer_PersistenceFailures(t *testing.T) {
	writeErr := errors.New("storage unavailable")
	tests := []struct {
		name                         string
		insertErr, getErr, updateErr error
	}{
		{name: "audit insert", insertErr: writeErr},
		{name: "summary read", getErr: writeErr},
		{name: "missing summary", getErr: storage.ErrNotFound},
		{name: "summary update", updateErr: writeErr},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newMaterializerReceiptFixture(gomock.NewController(t))
			current := testRequestSummary()
			log := entity.RequestLog{Queue: current.Queue, RequestID: current.RequestID, TimestampMs: 20, Type: entity.RequestLogTypeStatus, Status: entity.RequestStatusStarted}
			f.logs.EXPECT().Insert(gomock.Any(), log).Return(tt.insertErr)
			wantErr := tt.insertErr
			if tt.insertErr == nil {
				f.summaries.EXPECT().Get(gomock.Any(), current.RequestID).Return(current, tt.getErr)
				wantErr = tt.getErr
				if tt.getErr == nil {
					f.summaries.EXPECT().Update(gomock.Any(), gomock.Any(), int32(1), int32(2)).Return(tt.updateErr)
					wantErr = tt.updateErr
				}
			}
			require.ErrorIs(t, f.materializer.PersistLog(context.Background(), log), wantErr)
		})
	}
}

func TestLogWins(t *testing.T) {
	base := testRequestSummary()
	tests := []struct {
		name     string
		current  entity.RequestSummary
		incoming entity.RequestLog
		want     bool
	}{
		{
			name:    "accepted activates accepting receipt",
			current: entity.RequestSummary{Status: entity.RequestStatusAccepting, StatusTimestampMs: 200},
			incoming: entity.RequestLog{
				Status: entity.RequestStatusAccepted, TimestampMs: 100,
			},
			want: true,
		},
		{
			name:    "started activates accepting receipt despite older timestamp",
			current: entity.RequestSummary{Status: entity.RequestStatusAccepting, StatusTimestampMs: 200},
			incoming: entity.RequestLog{
				Status: entity.RequestStatusStarted, TimestampMs: 100,
			},
			want: true,
		},
		{
			name:    "late accepted does not replace started",
			current: entity.RequestSummary{Status: entity.RequestStatusStarted, StatusTimestampMs: 100},
			incoming: entity.RequestLog{
				Status: entity.RequestStatusAccepted, TimestampMs: 200,
			},
		},
		{
			name:    "versioned terminal beats newer unversioned status",
			current: entity.RequestSummary{Status: entity.RequestStatusSpeculating, StatusTimestampMs: 200},
			incoming: entity.RequestLog{
				Status: entity.RequestStatusLanded, RequestVersion: 1, TimestampMs: 100,
			},
			want: true,
		},
		{
			// A head funds several paths and builds them at once, so one build
			// starting says nothing about where the request is: it is still
			// speculating. Letting this win would also freeze the summary,
			// since nothing publishes again until the next position.
			name:    "a build event never becomes the current status",
			current: entity.RequestSummary{Status: entity.RequestStatusSpeculating, StatusTimestampMs: 100},
			incoming: entity.RequestLog{
				Type: entity.RequestLogTypeEvent, Event: entity.RequestEventBuilding, TimestampMs: 200,
			},
		},
		{
			name:    "a completed build event does not report the request finished",
			current: entity.RequestSummary{Status: entity.RequestStatusSpeculating, StatusTimestampMs: 100},
			incoming: entity.RequestLog{
				Type: entity.RequestLogTypeEvent, Event: entity.RequestEventBuilt, TimestampMs: 200,
			},
		},
		{
			name:    "a failed build event does not fail the request",
			current: entity.RequestSummary{Status: entity.RequestStatusSpeculating, StatusTimestampMs: 100},
			incoming: entity.RequestLog{
				Type: entity.RequestLogTypeEvent, Event: entity.RequestEventBuildFailed, TimestampMs: 200,
			},
		},
		{
			name:    "a cancelled build event does not override a landed request",
			current: entity.RequestSummary{Status: entity.RequestStatusLanded, RequestVersion: 2, StatusTimestampMs: 100},
			incoming: entity.RequestLog{
				Type: entity.RequestLogTypeEvent, Event: entity.RequestEventBuildCancelled, TimestampMs: 200,
			},
		},
		{
			// The position after the events still moves normally, so the
			// exclusion is of the events themselves, not of that whole window.
			name:    "the position after the build still wins",
			current: entity.RequestSummary{Status: entity.RequestStatusSpeculating, StatusTimestampMs: 100},
			incoming: entity.RequestLog{
				Status: entity.RequestStatusSpeculated, TimestampMs: 200,
			},
			want: true,
		},
		{
			name:    "unversioned terminal status has no terminal precedence",
			current: entity.RequestSummary{Status: entity.RequestStatusLanded, StatusTimestampMs: 100},
			incoming: entity.RequestLog{
				Status: entity.RequestStatusSpeculating, TimestampMs: 200,
			},
			want: true,
		},
		{
			name:    "nonterminal cannot replace versioned terminal",
			current: entity.RequestSummary{Status: entity.RequestStatusLanded, RequestVersion: 1, StatusTimestampMs: 100},
			incoming: entity.RequestLog{
				Status: entity.RequestStatusSpeculating, TimestampMs: 200,
			},
		},
		{
			name:    "higher terminal request version wins",
			current: entity.RequestSummary{Status: entity.RequestStatusError, RequestVersion: 1, StatusTimestampMs: 200},
			incoming: entity.RequestLog{
				Status: entity.RequestStatusLanded, RequestVersion: 2, TimestampMs: 100,
			},
			want: true,
		},
		{
			name:    "lower terminal request version loses",
			current: entity.RequestSummary{Status: entity.RequestStatusLanded, RequestVersion: 2, StatusTimestampMs: 100},
			incoming: entity.RequestLog{
				Status: entity.RequestStatusError, RequestVersion: 1, TimestampMs: 200,
			},
		},
		{
			name:    "equal terminal version uses later timestamp",
			current: entity.RequestSummary{Status: entity.RequestStatusError, RequestVersion: 2, StatusTimestampMs: 100},
			incoming: entity.RequestLog{
				Status: entity.RequestStatusLanded, RequestVersion: 2, TimestampMs: 200,
			},
			want: true,
		},
		{
			name:    "without terminal winner later timestamp wins",
			current: base,
			incoming: entity.RequestLog{
				Status: entity.RequestStatusStarted, TimestampMs: base.StatusTimestampMs + 1,
			},
			want: true,
		},
		{
			name:    "exact version and timestamp tie keeps current winner",
			current: entity.RequestSummary{Status: entity.RequestStatusError, RequestVersion: 2, StatusTimestampMs: 200},
			incoming: entity.RequestLog{
				Status: entity.RequestStatusLanded, RequestVersion: 2, TimestampMs: 200,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Cases above leave Type unset when the entry is a status, so the
			// table reads as being about the ordering rules under test. An
			// untyped entry is a status, matching UnmarshalRequestLog.
			incoming := tt.incoming
			if incoming.Type == "" {
				incoming.Type = entity.RequestLogTypeStatus
			}
			assert.Equal(t, tt.want, logWins(incoming, tt.current))
		})
	}
}

func testRequestSummary() entity.RequestSummary {
	return entity.RequestSummary{
		RequestID: "1", Queue: "q", ChangeURIs: []string{"phab://review.example.com/D1/1", "phab://review.example.com/D2/2"}, ReceivedAtMs: 10,
		Status: entity.RequestStatusAccepting, StatusTimestampMs: 10, Version: 1, Metadata: map[string]string{},
	}
}

func TestMaterializer_RejectsLegacyMissingIdentityBeforeProjection(t *testing.T) {
	f := newMaterializerReceiptFixture(gomock.NewController(t))
	current := testRequestSummary()
	current.ChangeURIs = []string{"unknown://review.example.com/review/1"}
	log := entity.RequestLog{Queue: current.Queue, RequestID: current.RequestID, TimestampMs: 20, Type: entity.RequestLogTypeStatus, Status: entity.RequestStatusAccepted}
	f.logs.EXPECT().Insert(gomock.Any(), log).Return(nil)
	f.summaries.EXPECT().Get(gomock.Any(), current.RequestID).Return(current, nil)
	require.Error(t, f.materializer.PersistLog(context.Background(), log))
}
