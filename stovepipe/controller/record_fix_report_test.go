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

func TestRecordFixReport(t *testing.T) {
	report := entity.FixReport{Queue: "main", ExecutorID: "repair", FixID: "42", Payload: json.RawMessage(` { "results": [] } `)}
	compact := report
	compact.Payload = json.RawMessage(`{"results":[]}`)
	for _, tt := range []struct {
		name       string
		createErr  error
		storedJSON string
		getErr     error
		publishErr error
		wantErr    error
	}{
		{name: "accepts before submission exists"},
		{name: "same report can recover a missed enqueue", createErr: storage.ErrAlreadyExists, storedJSON: string(compact.Payload)},
		{name: "failed enqueue is returned after persistence", publishErr: context.DeadlineExceeded, wantErr: context.DeadlineExceeded},
		{name: "different report cannot overwrite", createErr: storage.ErrAlreadyExists, storedJSON: `{"results":[{}]}`, wantErr: storage.ErrAlreadyExists},
		{name: "write failure", createErr: context.Canceled, wantErr: context.Canceled},
		{name: "duplicate lookup failure", createErr: storage.ErrAlreadyExists, getErr: context.Canceled, wantErr: context.Canceled},
	} {
		t.Run(tt.name, func(t *testing.T) {
			mocks := gomock.NewController(t)
			factory := storagemock.NewMockFactory(mocks)
			queue := storagemock.NewMockStorage(mocks)
			reports := storagemock.NewMockFixReportStore(mocks)
			factory.EXPECT().For(storage.Config{QueueName: "main"}).Return(queue, nil)
			queue.EXPECT().GetFixReportStore().Return(reports)
			create := reports.EXPECT().Create(gomock.Any(), compact).Return(tt.createErr)
			last := create
			if tt.createErr == storage.ErrAlreadyExists {
				last = reports.EXPECT().Get(gomock.Any(), report.ExecutorID, report.FixID, "").After(create).Return(entity.FixReport{Payload: json.RawMessage(tt.storedJSON)}, tt.getErr)
			}
			q := queuemock.NewMockQueue(mocks)
			registry, err := consumer.NewTopicRegistry([]consumer.TopicConfig{{Key: mq.TopicKeyFixTrack, Name: "fixtrack", Queue: q}})
			require.NoError(t, err)
			if tt.wantErr == nil || tt.publishErr != nil {
				publisher := queuemock.NewMockPublisher(mocks)
				q.EXPECT().Publisher().After(last).Return(publisher)
				publisher.EXPECT().Publish(gomock.Any(), "fixtrack", gomock.Any()).DoAndReturn(func(_ context.Context, _ string, message entityqueue.Message) error {
					require.Equal(t, "main", message.Tenant)
					require.NotEmpty(t, message.ID)
					require.JSONEq(t, `{"queue_name":"main","executor_id":"repair","fix_id":"42"}`, string(message.Payload))
					return tt.publishErr
				})
			}
			err = NewRecordFixReportController(factory, []string{"main"}, registry).RecordFixReport(t.Context(), report)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestRecordFixReportRejectsInvalidInput(t *testing.T) {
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
		{"oversized JSON", "main", "repair", "42", `{"results":"` + strings.Repeat("a", maxFixReportBytes) + `"}`},
	} {
		t.Run(tt.name, func(t *testing.T) {
			factory := storagemock.NewMockFactory(gomock.NewController(t))
			c := NewRecordFixReportController(factory, []string{"main"}, consumer.TopicRegistry{})
			err := c.RecordFixReport(t.Context(), entity.FixReport{Queue: tt.queue, ExecutorID: tt.executor, FixID: tt.fix, Payload: json.RawMessage(tt.payload)})
			require.ErrorIs(t, err, ErrInvalidRequest)
		})
	}
}

func TestNamedFixReportIdentity(t *testing.T) {
	m := gomock.NewController(t)
	f := storagemock.NewMockFactory(m)
	scoped := storagemock.NewMockStorage(m)
	store := storagemock.NewMockFixReportStore(m)
	q := queuemock.NewMockQueue(m)
	pub := queuemock.NewMockPublisher(m)
	registry, err := consumer.NewTopicRegistry([]consumer.TopicConfig{{Key: mq.TopicKeyFixTrack, Name: "reports", Queue: q}})
	require.NoError(t, err)
	c := NewRecordFixReportController(f, []string{"q"}, registry)
	f.EXPECT().For(storage.Config{QueueName: "q"}).Return(scoped, nil).AnyTimes()
	scoped.EXPECT().GetFixReportStore().Return(store).AnyTimes()
	q.EXPECT().Publisher().Return(pub).AnyTimes()
	type identity struct{ messageID, partition string }
	seen := map[string]identity{}
	content := map[string]entity.FixReport{}
	store.EXPECT().Create(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, r entity.FixReport) error {
		if _, ok := content[r.ReportID]; ok {
			return storage.ErrAlreadyExists
		}
		content[r.ReportID] = r
		return nil
	}).AnyTimes()
	store.EXPECT().Get(gomock.Any(), "e", "f", "refresh/1").DoAndReturn(func(context.Context, string, string, string) (entity.FixReport, error) {
		return content["refresh/1"], nil
	}).Times(2)
	pub.EXPECT().Publish(gomock.Any(), "reports", gomock.Any()).DoAndReturn(func(_ context.Context, _ string, msg entityqueue.Message) error {
		id := identity{msg.ID, msg.PartitionKey}
		require.NotEmpty(t, id.partition)
		var key mq.FixTrack
		require.NoError(t, mq.Unmarshal(msg.Payload, &key))
		if prior, ok := seen[key.ReportId]; ok {
			require.Equal(t, prior, id)
		} else {
			for _, prior := range seen {
				require.NotEqual(t, prior.messageID, id.messageID)
				require.NotEqual(t, prior.partition, id.partition)
			}
			seen[key.ReportId] = id
		}
		return nil
	}).Times(4)
	r := entity.FixReport{Queue: "q", ExecutorID: "e", FixID: "f", Payload: []byte(`{}`)}
	for _, id := range []string{"", "refresh/1", "refresh/2", "refresh/1"} {
		r.ReportID = id
		require.NoError(t, c.RecordFixReport(t.Context(), r))
	}
	r.Payload = []byte(`{"changed":true}`)
	require.ErrorIs(t, c.RecordFixReport(t.Context(), r), storage.ErrAlreadyExists)
	require.Len(t, seen, 3)
	r.ReportID = strings.Repeat("x", 256)
	require.ErrorIs(t, c.RecordFixReport(t.Context(), r), ErrInvalidRequest)
}
