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

package requestlog_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/uber-go/tally"
	basehook "github.com/uber/submitqueue/api/base/hook"
	entityqueue "github.com/uber/submitqueue/platform/base/messagequeue"
	"github.com/uber/submitqueue/platform/consumer"
	queuemock "github.com/uber/submitqueue/platform/extension/messagequeue/mock"
	"github.com/uber/submitqueue/stovepipe/core/hookevent"
	"github.com/uber/submitqueue/stovepipe/core/requestlog"
	"github.com/uber/submitqueue/stovepipe/entity"
	"github.com/uber/submitqueue/stovepipe/extension/storage"
	storagemock "github.com/uber/submitqueue/stovepipe/extension/storage/mock"
	"go.uber.org/mock/gomock"
)

func TestMaterializerPublishesRetainedFixHookOnReplay(t *testing.T) {
	for _, milestone := range []struct {
		logEvent entity.RequestEvent
		hookType hookevent.Type
	}{
		{entity.RequestEventFixDispatched, hookevent.TypeFixDispatched},
		{entity.RequestEventFixAvailable, hookevent.TypeFixAvailable},
	} {
		t.Run(string(milestone.logEvent), func(t *testing.T) {
			ctx := t.Context()
			ctrl := gomock.NewController(t)
			store := storagemock.NewMockStorage(ctrl)
			requestLogs := storagemock.NewMockRequestLogStore(ctrl)
			store.EXPECT().GetRequestLogStore().Return(requestLogs).Times(2)
			publisher := queuemock.NewMockPublisher(ctrl)
			queue := queuemock.NewMockQueue(ctrl)
			queue.EXPECT().Publisher().Return(publisher).Times(2)
			registry, err := consumer.NewTopicRegistry([]consumer.TopicConfig{{Key: basehook.TopicKeyHook, Name: "hooks", Queue: queue}})
			require.NoError(t, err)
			materializer := requestlog.NewMaterializer(tally.NoopScope, requestlog.WithHookPublishing(registry, hookevent.FixLifecycleEvent))
			retained := entity.RequestLog{Queue: "main", RequestID: int64(1), ID: "occurrence", Event: milestone.logEvent, TimestampMs: 1234,
				Metadata: map[string]string{requestlog.MetadataKeyExecutorID: "executor", requestlog.MetadataKeyFixID: "fix",
					requestlog.MetadataKeyChangeURL: "https://example.org/repo/pull/42", requestlog.MetadataKeyChangeReused: "true"}}
			replay := retained
			replay.TimestampMs++
			var attempts []entityqueue.Message
			fixes := storagemock.NewMockFixSummaryStore(ctrl)
			store.EXPECT().GetFixSummaryStore().Return(fixes).Times(2)
			summary := entity.FixSummary{RequestID: retained.RequestID, ExecutorID: "executor", FixID: "fix", Version: 1}
			if milestone.logEvent == entity.RequestEventFixDispatched {
				summary.DispatchedAtMs = retained.TimestampMs
			} else {
				summary.AvailableAtMs = retained.TimestampMs
				summary.ChangeURL = retained.Metadata[requestlog.MetadataKeyChangeURL]
			}
			gomock.InOrder(
				requestLogs.EXPECT().Create(ctx, retained).Return(nil),
				fixes.EXPECT().Get(ctx, retained.RequestID, "executor", "fix").Return(entity.FixSummary{}, storage.ErrNotFound),
				fixes.EXPECT().Create(ctx, summary).Return(nil),
				publisher.EXPECT().Publish(ctx, "hooks", gomock.Any()).DoAndReturn(func(_ context.Context, _ string, msg entityqueue.Message) error {
					attempts = append(attempts, msg)
					return context.DeadlineExceeded
				}),
				requestLogs.EXPECT().Create(ctx, replay).Return(storage.ErrAlreadyExists),
				requestLogs.EXPECT().Get(ctx, retained.RequestID, retained.ID).Return(retained, nil),
				fixes.EXPECT().Get(ctx, retained.RequestID, "executor", "fix").Return(summary, nil),
				publisher.EXPECT().Publish(ctx, "hooks", gomock.Any()).DoAndReturn(func(_ context.Context, _ string, msg entityqueue.Message) error {
					attempts = append(attempts, msg)
					return nil
				}),
			)
			require.ErrorIs(t, materializer.PersistLog(ctx, store, retained), context.DeadlineExceeded)
			require.NoError(t, materializer.PersistLog(ctx, store, replay))
			require.Len(t, attempts, 2)
			require.Equal(t, attempts[0].ID, attempts[1].ID)
			require.Equal(t, attempts[0].Payload, attempts[1].Payload)
			require.Equal(t, entity.FormatRequestID(retained.RequestID), attempts[1].PartitionKey)
			event := &basehook.HookEvent{}
			require.NoError(t, basehook.Unmarshal(attempts[1].Payload, event))
			require.Equal(t, string(milestone.hookType), event.GetType())
			require.Equal(t, retained.TimestampMs, event.GetTimestampMs())
			require.Equal(t, map[string]any{"queue": retained.Queue, "request_id": "1", "request_log_id": retained.ID}, event.GetPayload().AsMap())
		})
	}
}
