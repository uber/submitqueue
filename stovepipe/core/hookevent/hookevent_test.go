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

package hookevent

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	basehook "github.com/uber/submitqueue/api/base/hook"
	"github.com/uber/submitqueue/stovepipe/core/requestlog"
	"github.com/uber/submitqueue/stovepipe/entity"
)

const (
	testQueue = "monorepo/main"
	testID    = int64(7)
)

func testRequest() entity.Request {
	return entity.Request{
		ID:      testID,
		Queue:   testQueue,
		URI:     "git://remote/monorepo/main/abc123",
		BaseURI: "git://remote/monorepo/main/def456",
	}
}

func TestConstructors(t *testing.T) {
	tests := []struct {
		name     string
		build    func(entity.Request) *basehook.HookEvent
		wantType Type
	}{
		{
			name:     "started",
			build:    NewValidationRepositoryStarted,
			wantType: TypeValidationRepositoryStarted,
		},
		{
			name:     "recorded",
			build:    NewValidationRepositoryRecorded,
			wantType: TypeValidationRepositoryRecorded,
		},
		{
			name:     "cancelled",
			build:    NewValidationRepositoryCancelled,
			wantType: TypeValidationRepositoryCancelled,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			event := tt.build(testRequest())
			require.NoError(t, basehook.Validate(event))

			assert.Equal(t, Source, event.GetSource())
			assert.Equal(t, string(tt.wantType), event.GetType())
			assert.Positive(t, event.GetTimestampMs())

			// The wire field names a consumer in another repository reads. The
			// request's uri and base uri are deliberately absent: a hook
			// resolves those from storage.
			assert.Equal(t, map[string]any{
				"queue":      testQueue,
				"request_id": "7",
			}, event.GetPayload().AsMap())
		})
	}
}

// The id is derived from the transition rather than the clock, which is what
// lets the queue dedupe a redelivery.
func TestNewValidationRepositoryRecorded_IDIsStable(t *testing.T) {
	first := NewValidationRepositoryRecorded(testRequest())
	second := NewValidationRepositoryRecorded(testRequest())

	assert.Equal(t, first.GetId(), second.GetId())
}

func TestConstructors_IDsDifferByType(t *testing.T) {
	started := NewValidationRepositoryStarted(testRequest())
	recorded := NewValidationRepositoryRecorded(testRequest())
	cancelled := NewValidationRepositoryCancelled(testRequest())

	assert.NotEqual(t, started.GetId(), recorded.GetId())
	assert.NotEqual(t, started.GetId(), cancelled.GetId())
	assert.NotEqual(t, recorded.GetId(), cancelled.GetId())
}

func TestIssueTransitionIdentity(t *testing.T) {
	for _, tt := range []struct {
		name       string
		build      func(string, entity.IssueLog) *basehook.HookEvent
		eventType  Type
		buildField string
	}{
		{"opened", NewIssueOpened, TypeIssueOpened, "opening_build_id"},
		{"closed", NewIssueClosed, TypeIssueClosed, "closing_build_id"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			log := entity.IssueLog{TaskID: "task", UnitID: "unit", BuildID: "build/1", Event: entity.IssueEventOpened, TimestampMs: 1234}
			event := tt.build(testQueue, log)
			require.NoError(t, basehook.Validate(event))
			assert.Equal(t, int64(1234), event.GetTimestampMs())
			assert.Equal(t, Source, event.GetSource())
			assert.Equal(t, string(tt.eventType), event.GetType())
			assert.Equal(t, map[string]any{"queue": testQueue, "task_id": "task", "unit_id": "unit", tt.buildField: "build/1"}, event.GetPayload().AsMap())
			assert.Equal(t, event, tt.build(testQueue, log))
			for _, field := range []string{"queue", "task", "unit", "build"} {
				t.Run(field, func(t *testing.T) {
					other, queue := log, testQueue
					switch field {
					case "queue":
						queue += "/other"
					case "task":
						other.TaskID += "/other"
					case "unit":
						other.UnitID = ""
					case "build":
						other.BuildID = "build/2"
					}
					changed := tt.build(queue, other)
					require.NoError(t, basehook.Validate(changed))
					assert.NotEqual(t, event.GetId(), changed.GetId())
				})
			}
		})
	}
}

func TestIssueEventTypesHaveDistinctIDs(t *testing.T) {
	log := entity.IssueLog{TaskID: "task", UnitID: "", BuildID: "build/1", TimestampMs: 1234}
	require.NotEqual(t, NewIssueOpened(testQueue, log).GetId(), NewIssueClosed(testQueue, log).GetId())
	require.NoError(t, basehook.Validate(NewIssueClosed(testQueue, log)))
}

func TestProjectAnalysisCompletedIdentity(t *testing.T) {
	log := entity.RequestLog{Queue: testQueue, RequestID: testID, TimestampMs: 1234}
	event := NewProjectAnalysisCompleted(log)
	require.NoError(t, basehook.Validate(event))
	assert.Equal(t, Source, event.GetSource())
	assert.Equal(t, string(TypeProjectAnalysisCompleted), event.GetType())
	assert.Equal(t, int64(1234), event.GetTimestampMs())
	assert.Equal(t, map[string]any{"queue": testQueue, "request_id": "7"}, event.GetPayload().AsMap())
	assert.Equal(t, basehook.NewEventID(Source, string(TypeProjectAnalysisCompleted), "62155a34b022586e3d0ee04b3014d5a2e342b74a3db10443bde33cc0ffc58dbf", unversioned), event.GetId())
	assert.Equal(t, event, NewProjectAnalysisCompleted(log))
	other := log
	other.RequestID = int64(8)
	assert.NotEqual(t, event.GetId(), NewProjectAnalysisCompleted(other).GetId())
	other = log
	other.Queue = "another/main"
	assert.NotEqual(t, event.GetId(), NewProjectAnalysisCompleted(other).GetId())
	assert.NotEqual(t, event.GetId(), NewValidationRepositoryRecorded(testRequest()).GetId())
}

func TestFixSubmittedIdentity(t *testing.T) {
	log := entity.RequestLog{Queue: testQueue, RequestID: testID, TimestampMs: 1234, Metadata: map[string]string{
		requestlog.MetadataKeyBuildID: "opening/build", requestlog.MetadataKeyTaskID: "test",
		requestlog.MetadataKeyUnitID: "", requestlog.MetadataKeyExecutorID: "repair", requestlog.MetadataKeyFixID: "shared-fix",
	}}
	event := NewFixSubmitted(log)
	require.NoError(t, basehook.Validate(event))
	assert.Equal(t, Source, event.GetSource())
	assert.Equal(t, string(TypeFixSubmitted), event.GetType())
	assert.Equal(t, int64(1234), event.GetTimestampMs())
	assert.Equal(t, map[string]any{
		"queue": testQueue, "opening_build_id": "opening/build", "task_id": "test", "unit_id": "", "executor_id": "repair",
	}, event.GetPayload().AsMap())
	assert.Equal(t, event, NewFixSubmitted(log))
	for _, field := range []string{"queue", requestlog.MetadataKeyBuildID, requestlog.MetadataKeyTaskID, requestlog.MetadataKeyUnitID, requestlog.MetadataKeyExecutorID} {
		t.Run(field, func(t *testing.T) {
			other := log
			other.Metadata = map[string]string{}
			for key, value := range log.Metadata {
				other.Metadata[key] = value
			}
			if field == "queue" {
				other.Queue += "/other"
			} else {
				other.Metadata[field] += "/other"
			}
			changed := NewFixSubmitted(other)
			require.NoError(t, basehook.Validate(changed))
			assert.NotEqual(t, event.GetId(), changed.GetId())
		})
	}
}

func TestFixLifecycleEventReferencesTheRetainedOccurrence(t *testing.T) {
	log := entity.RequestLog{ID: "dispatched", Queue: testQueue, RequestID: testID, Event: entity.RequestEventFixDispatched, TimestampMs: 1234, Metadata: map[string]string{
		requestlog.MetadataKeyExecutorID: "repair", requestlog.MetadataKeyFixID: "fix",
	}}
	dispatched := FixLifecycleEvent(log)
	require.Equal(t, string(TypeFixDispatched), dispatched.GetType())
	require.Equal(t, map[string]any{"queue": testQueue, "request_id": "7", "request_log_id": "dispatched"}, dispatched.GetPayload().AsMap())
	log.Event, log.ID = entity.RequestEventFixAvailable, "change-1"
	log.Metadata[requestlog.MetadataKeyChangeURL] = "https://example.org/pull/1"
	available := FixLifecycleEvent(log)
	require.Equal(t, string(TypeFixAvailable), available.GetType())
	require.Equal(t, map[string]any{"queue": testQueue, "request_id": "7", "request_log_id": "change-1"}, available.GetPayload().AsMap())
	log.ID = "change-2"
	require.NotEqual(t, available.GetId(), FixLifecycleEvent(log).GetId())
	log.Event = entity.RequestEventFixSubmitted
	require.Nil(t, FixLifecycleEvent(log))
}

func TestRequestEventDecimalPrecision(t *testing.T) {
	request := testRequest()
	request.ID = 9007199254740993
	got := NewValidationRepositoryRecorded(request)
	require.Equal(t, "9007199254740993", got.GetPayload().AsMap()["request_id"])
	require.Equal(t, basehook.NewEventID(Source, string(TypeValidationRepositoryRecorded), "9007199254740993", unversioned), got.GetId())
}
