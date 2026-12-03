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

package controller

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	entityqueue "github.com/uber/submitqueue/platform/base/messagequeue"
	"github.com/uber/submitqueue/platform/consumer"
	queuemock "github.com/uber/submitqueue/platform/extension/messagequeue/mock"
	mq "github.com/uber/submitqueue/stovepipe/core/messagequeue"
	"github.com/uber/submitqueue/stovepipe/entity"
	"github.com/uber/submitqueue/stovepipe/extension/storage"
	storagemock "github.com/uber/submitqueue/stovepipe/extension/storage/mock"
	"go.uber.org/mock/gomock"
)

func TestRecordFixResult(t *testing.T) {
	result := entity.FixResult{Queue: "main", ExecutorID: "repair", FixID: "42", ResultJSON: json.RawMessage(` { "results": [] } `)}
	compact := result
	compact.ResultJSON = json.RawMessage(`{"results":[]}`)
	for _, tt := range []struct {
		name       string
		createErr  error
		storedJSON string
		getErr     error
		publishErr error
		wantErr    error
	}{
		{name: "accepts before submission exists"},
		{name: "same result can recover a missed enqueue", createErr: storage.ErrAlreadyExists, storedJSON: string(compact.ResultJSON)},
		{name: "failed enqueue is returned after persistence", publishErr: context.DeadlineExceeded, wantErr: context.DeadlineExceeded},
		{name: "different result cannot overwrite", createErr: storage.ErrAlreadyExists, storedJSON: `{"results":[{}]}`, wantErr: storage.ErrAlreadyExists},
		{name: "write failure", createErr: context.Canceled, wantErr: context.Canceled},
		{name: "duplicate lookup failure", createErr: storage.ErrAlreadyExists, getErr: context.Canceled, wantErr: context.Canceled},
	} {
		t.Run(tt.name, func(t *testing.T) {
			mocks := gomock.NewController(t)
			factory := storagemock.NewMockFactory(mocks)
			queue := storagemock.NewMockStorage(mocks)
			results := storagemock.NewMockFixResultStore(mocks)
			factory.EXPECT().For(storage.Config{QueueName: "main"}).Return(queue, nil)
			queue.EXPECT().GetFixResultStore().Return(results)
			create := results.EXPECT().Create(gomock.Any(), compact).Return(tt.createErr)
			last := create
			if tt.createErr == storage.ErrAlreadyExists {
				last = results.EXPECT().Get(gomock.Any(), result.ExecutorID, result.FixID).After(create).Return(entity.FixResult{ResultJSON: json.RawMessage(tt.storedJSON)}, tt.getErr)
			}
			q := queuemock.NewMockQueue(mocks)
			registry, err := consumer.NewTopicRegistry([]consumer.TopicConfig{{Key: mq.TopicKeyFixReconcile, Name: "fixreconcile", Queue: q}})
			require.NoError(t, err)
			if tt.wantErr == nil || tt.publishErr != nil {
				publisher := queuemock.NewMockPublisher(mocks)
				q.EXPECT().Publisher().After(last).Return(publisher)
				publisher.EXPECT().Publish(gomock.Any(), "fixreconcile", gomock.Any()).DoAndReturn(func(_ context.Context, _ string, message entityqueue.Message) error {
					require.Equal(t, "main", message.Tenant)
					require.NotEmpty(t, message.ID)
					require.JSONEq(t, `{"queue_name":"main","executor_id":"repair","fix_id":"42"}`, string(message.Payload))
					return tt.publishErr
				})
			}
			err = NewRecordFixResultController(factory, []string{"main"}, registry).RecordFixResult(t.Context(), result)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestRecordFixResultRejectsInvalidInput(t *testing.T) {
	for _, tt := range []struct {
		name, queue, executor, fix, payload string
	}{
		{"unknown queue", "other", "repair", "42", `{}`},
		{"missing executor", "main", "", "42", `{}`},
		{"missing fix", "main", "repair", "", `{}`},
		{"oversized executor", "main", strings.Repeat("e", 129), "42", `{}`},
		{"oversized fix", "main", "repair", strings.Repeat("f", 256), `{}`},
		{"malformed JSON", "main", "repair", "42", `{"results":[}`},
		{"non-object JSON", "main", "repair", "42", `[]`},
		{"oversized JSON", "main", "repair", "42", `{"results":"` + strings.Repeat("a", maxFixResultBytes) + `"}`},
	} {
		t.Run(tt.name, func(t *testing.T) {
			factory := storagemock.NewMockFactory(gomock.NewController(t))
			c := NewRecordFixResultController(factory, []string{"main"}, consumer.TopicRegistry{})
			err := c.RecordFixResult(t.Context(), entity.FixResult{Queue: tt.queue, ExecutorID: tt.executor, FixID: tt.fix, ResultJSON: json.RawMessage(tt.payload)})
			require.ErrorIs(t, err, ErrInvalidRequest)
		})
	}
}
