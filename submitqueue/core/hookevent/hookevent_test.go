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
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	basehook "github.com/uber/submitqueue/api/base/hook"
	"github.com/uber/submitqueue/submitqueue/entity"
)

func TestNewRequestReceived(t *testing.T) {
	tests := []struct {
		name    string
		summary entity.RequestSummary
	}{
		{
			name:    "one change in a queue with a slash",
			summary: entity.RequestSummary{RequestID: "1149", Queue: "acme/monorepo", ChangeURIs: []string{"github://github.com/acme/monorepo/pull/42/abc123"}, Status: entity.RequestStatusAccepted, ReceivedAtMs: 100},
		},
		{
			name:    "a stack, received under a later status",
			summary: entity.RequestSummary{RequestID: "7", Queue: "demo-queue", ChangeURIs: []string{"uri/1", "uri/2"}, Status: entity.RequestStatusStarted, RequestVersion: 1, ReceivedAtMs: 200},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			events := NewRequestReceived(tt.summary)

			require.Len(t, events, len(tt.summary.ChangeURIs))
			for i, event := range events {
				uri := tt.summary.ChangeURIs[i]
				require.NoError(t, basehook.Validate(event))
				assert.Equal(t, Source, event.GetSource())
				assert.Equal(t, string(TypeRequestReceived), event.GetType())
				assert.Zero(t, event.GetVersion())
				assert.Equal(t, tt.summary.ReceivedAtMs, event.GetTimestampMs())
				assert.Equal(t, tt.summary.Queue, event.GetPayload().GetFields()["queue"].GetStringValue())
				assert.Equal(t, tt.summary.RequestID, event.GetPayload().GetFields()["request_id"].GetStringValue())
				assert.Equal(t, uri, event.GetPayload().GetFields()["change_uri"].GetStringValue())
				assert.Equal(t, basehook.NewEventID(Source, string(TypeRequestReceived), changeSubject(tt.summary, uri), 0), event.GetId())
			}

			later := tt.summary
			later.Status, later.RequestVersion = entity.RequestStatusLanded, 5
			assert.Equal(t, eventIDs(events), eventIDs(NewRequestReceived(later)), "a request is received once, whatever its status now")
		})
	}
}

func TestNewRequestFinished(t *testing.T) {
	tests := []struct {
		name      string
		status    entity.RequestStatus
		version   int32
		wantType  Type
		wantEvent bool
	}{
		{name: "landed", status: entity.RequestStatusLanded, version: 5, wantType: TypeRequestLanded, wantEvent: true},
		{name: "failed", status: entity.RequestStatusError, version: 3, wantType: TypeRequestFailed, wantEvent: true},
		{name: "failed before the pipeline saved the request", status: entity.RequestStatusError, version: 0, wantType: TypeRequestFailed, wantEvent: true},
		{name: "cancelled", status: entity.RequestStatusCancelled, version: 4, wantType: TypeRequestCancelled, wantEvent: true},
		{name: "unfinished status", status: entity.RequestStatusBatched, version: 2},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			summary := entity.RequestSummary{RequestID: "1149", Queue: "acme/monorepo", ChangeURIs: []string{"uri/1", "uri/2"}, Status: tt.status, RequestVersion: tt.version, StatusTimestampMs: 300}

			events := NewRequestFinished(summary)

			if !tt.wantEvent {
				assert.Empty(t, events)
				return
			}
			require.Len(t, events, len(summary.ChangeURIs))
			for i, event := range events {
				uri := summary.ChangeURIs[i]
				require.NoError(t, basehook.Validate(event))
				assert.Equal(t, string(tt.wantType), event.GetType())
				assert.Equal(t, tt.version, event.GetVersion())
				assert.Equal(t, summary.StatusTimestampMs, event.GetTimestampMs())
				assert.Equal(t, uri, event.GetPayload().GetFields()["change_uri"].GetStringValue())
				assert.Equal(t, basehook.NewEventID(Source, string(tt.wantType), changeSubject(summary, uri), tt.version), event.GetId())
			}
		})
	}
}

func TestNewRequestStatusChanged(t *testing.T) {
	tests := []struct {
		name      string
		status    entity.RequestStatus
		wantEvent bool
	}{
		{name: "validating", status: entity.RequestStatusValidating, wantEvent: true},
		{name: "validated", status: entity.RequestStatusValidated, wantEvent: true},
		{name: "batching", status: entity.RequestStatusBatching, wantEvent: true},
		{name: "batched", status: entity.RequestStatusBatched, wantEvent: true},
		{name: "speculating", status: entity.RequestStatusSpeculating, wantEvent: true},
		{name: "speculated", status: entity.RequestStatusSpeculated, wantEvent: true},
		{name: "landing", status: entity.RequestStatusLanding, wantEvent: true},
		{name: "accepted is the receipt, not a pipeline status", status: entity.RequestStatusAccepted},
		{name: "started precedes the pipeline", status: entity.RequestStatusStarted},
		{name: "cancelling is a user's intent, not a pipeline status", status: entity.RequestStatusCancelling},
		{name: "a finished status has its own event", status: entity.RequestStatusLanded},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			summary := entity.RequestSummary{RequestID: "1149", Queue: "acme/monorepo", ChangeURIs: []string{"uri/1", "uri/2"}, Status: tt.status, RequestVersion: 3, StatusTimestampMs: 300}

			events := NewRequestStatusChanged(summary)

			if !tt.wantEvent {
				assert.Empty(t, events)
				return
			}
			require.Len(t, events, len(summary.ChangeURIs))
			for i, event := range events {
				uri := summary.ChangeURIs[i]
				require.NoError(t, basehook.Validate(event))
				assert.Equal(t, string(TypeRequestStatusChanged), event.GetType())
				assert.Zero(t, event.GetVersion())
				assert.Equal(t, summary.StatusTimestampMs, event.GetTimestampMs())
				assert.Equal(t, uri, event.GetPayload().GetFields()[PayloadKeyChangeURI].GetStringValue())
				assert.Equal(t, string(tt.status), event.GetPayload().GetFields()[PayloadKeyStatus].GetStringValue())
			}

			restated := summary
			restated.RequestVersion, restated.StatusTimestampMs = 4, 400
			assert.Equal(t, eventIDs(events), eventIDs(NewRequestStatusChanged(restated)), "a restated move mints the same ids")
			other := summary
			other.Status = entity.RequestStatusValidating
			if tt.status == entity.RequestStatusValidating {
				other.Status = entity.RequestStatusLanding
			}
			assert.NotEqual(t, eventIDs(events), eventIDs(NewRequestStatusChanged(other)), "each status mints its own ids")
		})
	}
}

func TestNewBuild(t *testing.T) {
	build := Build{
		Queue: "acme/monorepo", BatchID: "b1", ID: "build-42", PathID: "p1", Attempt: 2,
		URL: "https://ci.example/builds/42",
		Requests: []BuildRequest{
			{ID: "1149", ChangeURIs: []string{"uri/1", "uri/2"}},
			{ID: "1150", ChangeURIs: []string{"uri/3"}},
		},
	}
	wantRequests := []any{
		map[string]any{PayloadKeyRequestID: "1149", PayloadKeyChangeURIs: []any{"uri/1", "uri/2"}},
		map[string]any{PayloadKeyRequestID: "1150", PayloadKeyChangeURIs: []any{"uri/3"}},
	}
	withoutURL := build
	withoutURL.URL = ""
	stopped := build
	stopped.CancelledBy = CancelledBySubmitQueue

	tests := []struct {
		name  string
		build Build
		event BuildEvent
		// wantExtra are the payload fields beyond the ones every event carries.
		wantExtra map[string]any
	}{
		{name: "scheduled", build: build, event: BuildEventScheduled, wantExtra: map[string]any{PayloadKeyBuildURL: build.URL}},
		{name: "started", build: build, event: BuildEventStarted, wantExtra: map[string]any{PayloadKeyBuildURL: build.URL}},
		{name: "succeeded", build: build, event: BuildEventSucceeded, wantExtra: map[string]any{PayloadKeyBuildURL: build.URL}},
		{name: "failed", build: build, event: BuildEventFailed, wantExtra: map[string]any{PayloadKeyBuildURL: build.URL}},
		{name: "a build without a URL leaves it out", build: withoutURL, event: BuildEventScheduled, wantExtra: map[string]any{}},
		{
			name:      "a build SubmitQueue stopped says so",
			build:     stopped,
			event:     BuildEventCancelled,
			wantExtra: map[string]any{PayloadKeyBuildURL: build.URL, PayloadKeyCancelledBy: CancelledBySubmitQueue},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			event := NewBuild(tt.build, tt.event, 500)

			require.NoError(t, basehook.Validate(event))
			assert.Equal(t, Source, event.GetSource())
			assert.Equal(t, string(TypeRequestBuild), event.GetType())
			assert.Equal(t, int64(500), event.GetTimestampMs())
			want := map[string]any{
				PayloadKeyQueue: "acme/monorepo", PayloadKeyBuildEvent: string(tt.event), PayloadKeyBatchID: "b1",
				PayloadKeyBuildID: "build-42", PayloadKeyPathID: "p1", PayloadKeyAttempt: "2", PayloadKeyRequests: wantRequests,
			}
			for key, value := range tt.wantExtra {
				want[key] = value
			}
			assert.Equal(t, want, event.GetPayload().AsMap())

			assert.Equal(t, event.GetId(), NewBuild(tt.build, tt.event, 900).GetId(), "a republish mints the same id")
			otherBuild := tt.build
			otherBuild.ID = "build-43"
			assert.NotEqual(t, event.GetId(), NewBuild(otherBuild, tt.event, 500).GetId(), "each build mints its own id")
			otherQueue := tt.build
			otherQueue.Queue = "acme/other"
			assert.NotEqual(t, event.GetId(), NewBuild(otherQueue, tt.event, 500).GetId(), "a build id is unique only within its queue")
		})
	}
	assert.NotEqual(t, NewBuild(build, BuildEventScheduled, 500).GetId(), NewBuild(build, BuildEventStarted, 500).GetId(), "each event of a build has its own id")
}

func TestChangeSubject(t *testing.T) {
	tests := []struct {
		name string
		a, b entity.RequestSummary
		aURI string
		bURI string
	}{
		{
			name: "same id in different queues",
			a:    entity.RequestSummary{RequestID: "1", Queue: "queue-a"},
			b:    entity.RequestSummary{RequestID: "1", Queue: "queue-b"},
			aURI: "uri/1", bURI: "uri/1",
		},
		{
			name: "boundary between queue and id moves",
			a:    entity.RequestSummary{RequestID: "23", Queue: "q1"},
			b:    entity.RequestSummary{RequestID: "3", Queue: "q12"},
			aURI: "uri/1", bURI: "uri/1",
		},
		{
			name: "different changes of one request",
			a:    entity.RequestSummary{RequestID: "1", Queue: "q"},
			b:    entity.RequestSummary{RequestID: "1", Queue: "q"},
			aURI: "uri/1", bURI: "uri/2",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.NotEqual(t, changeSubject(tt.a, tt.aURI), changeSubject(tt.b, tt.bURI))
			assert.NotContains(t, changeSubject(tt.a, tt.aURI), "/")
		})
	}
}

func eventIDs(events []*basehook.HookEvent) []string {
	ids := make([]string, 0, len(events))
	for _, event := range events {
		ids = append(ids, event.GetId())
	}
	return ids
}

func TestNewRequestFinished_FailureFields(t *testing.T) {
	longReason := strings.Repeat("é", maxFailureReasonRunes+10)
	tests := []struct {
		name       string
		status     entity.RequestStatus
		lastError  string
		metadata   map[string]string
		wantFields map[string]string
	}{
		{
			name:      "failed with a category and a reason",
			status:    entity.RequestStatusError,
			lastError: "custom validation failed: missing approval",
			metadata:  map[string]string{entity.RequestLogMetadataKeyFailureCategory: "validation_rejected", "dlq.original_topic": "validate"},
			wantFields: map[string]string{
				PayloadKeyFailureCategory: "validation_rejected",
				PayloadKeyFailureReason:   "custom validation failed: missing approval",
			},
		},
		{
			name:      "a duplicate names the request it repeats",
			status:    entity.RequestStatusError,
			lastError: "request 94 is a duplicate of in-flight request 93",
			metadata:  map[string]string{entity.RequestLogMetadataKeyFailureCategory: "duplicate", entity.RequestLogMetadataKeyDuplicateOf: "93"},
			wantFields: map[string]string{
				PayloadKeyFailureCategory: "duplicate",
				PayloadKeyFailureReason:   "request 94 is a duplicate of in-flight request 93",
				PayloadKeyDuplicateOf:     "93",
			},
		},
		{
			name:      "a merge conflict names its files",
			status:    entity.RequestStatusError,
			lastError: "merge conflict: foo.go",
			metadata:  map[string]string{entity.RequestLogMetadataKeyFailureCategory: "merge_conflict", entity.RequestLogMetadataKeyConflictingFiles: "foo.go\nbar.go"},
			wantFields: map[string]string{
				PayloadKeyFailureCategory:  "merge_conflict",
				PayloadKeyFailureReason:    "merge conflict: foo.go",
				PayloadKeyConflictingFiles: "foo.go\nbar.go",
			},
		},
		{
			name:       "failed without a category",
			status:     entity.RequestStatusError,
			lastError:  "land failed",
			wantFields: map[string]string{PayloadKeyFailureReason: "land failed"},
		},
		{
			name:       "a long reason is cut",
			status:     entity.RequestStatusError,
			lastError:  longReason,
			wantFields: map[string]string{PayloadKeyFailureReason: strings.Repeat("é", maxFailureReasonRunes-1) + "…"},
		},
		{
			name:     "failed with no details",
			status:   entity.RequestStatusError,
			metadata: map[string]string{"resent": "true"},
		},
		{
			name:      "failed carries the stage it failed in",
			status:    entity.RequestStatusError,
			lastError: "no speculation path could pass",
			metadata:  map[string]string{entity.RequestLogMetadataKeyFailureCategory: "build_failed", entity.RequestLogMetadataKeyStage: "speculating"},
			wantFields: map[string]string{
				PayloadKeyFailureCategory: "build_failed",
				PayloadKeyFailureReason:   "no speculation path could pass",
				PayloadKeyStage:           "speculating",
			},
		},
		{
			name:       "cancelled carries the stage it was cancelled in, and no failure fields",
			status:     entity.RequestStatusCancelled,
			lastError:  "ignored",
			metadata:   map[string]string{entity.RequestLogMetadataKeyFailureCategory: "build_failed", entity.RequestLogMetadataKeyStage: "landing"},
			wantFields: map[string]string{PayloadKeyStage: "landing"},
		},
		{
			name:      "landed carries no failure fields and no stage",
			status:    entity.RequestStatusLanded,
			lastError: "ignored",
			metadata: map[string]string{
				entity.RequestLogMetadataKeyFailureCategory: "build_failed", entity.RequestLogMetadataKeyDuplicateOf: "93", entity.RequestLogMetadataKeyStage: "landing",
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			summary := entity.RequestSummary{RequestID: "1", Queue: "q", ChangeURIs: []string{"uri/1"}, Status: tt.status, RequestVersion: 2, LastError: tt.lastError, Metadata: tt.metadata}

			events := NewRequestFinished(summary)

			require.Len(t, events, 1)
			got := map[string]string{}
			for key, value := range events[0].GetPayload().GetFields() {
				got[key] = value.GetStringValue()
			}
			want := map[string]string{PayloadKeyQueue: "q", PayloadKeyRequestID: "1", PayloadKeyChangeURI: "uri/1"}
			for key, value := range tt.wantFields {
				want[key] = value
			}
			assert.Equal(t, want, got)
		})
	}
}
