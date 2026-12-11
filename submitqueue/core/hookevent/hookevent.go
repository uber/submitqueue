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

// Package hookevent holds SubmitQueue's hook events: the source it reports, the
// types it publishes, and a constructor per type. Centralizing them keeps the
// wire contract in one place, so a publisher names an event rather than
// assembling one.
//
// The events follow a request's public status, the one its summary shows: one
// when the request is received, one each time it moves to a pipeline status
// (validating through landing), and one when it lands, fails or is cancelled.
// Alongside them, request.build reports each build verifying one of a batch's
// speculation paths: when SubmitQueue triggers it, when the runner first reports
// it running, and when it finishes. A build is not a status: a batch runs
// several, so these say nothing about where its requests are. Each is one event
// per build naming every request the build applies and its changes: those of the
// batches its path assumes land, in queue order, then the batch's own, so the
// last is the request under test. They are published by the orchestrator and
// partitioned by build.
// Deriving them from the summary rather than from pipeline transitions keeps
// every hook in step with what a user sees, including a request whose start
// failed before the pipeline saved it.
//
// Each status announces one event per change of the request, so a hook that
// retries one change's failed side effect never repeats the others'. Payloads
// carry the queue, the request id, and that change's URI. A request.failed
// payload also carries the failure's category, its reason, and the details a
// category has (the request a duplicate repeats, a merge conflict's paths),
// when the request has them, so a hook can say why without asking for the
// summary. A request.failed or request.cancelled payload carries the pipeline
// status the request was in when it finished, when the orchestrator's terminal
// log recorded one.
// The gateway
// publishes these events and the orchestrator's hook stage consumes them, and a
// hook there cannot read the gateway's store, so the payload carries what a
// hook needs to reach the change. A request's URIs never change, so they cannot
// go stale on redelivery. See doc/rfc/hook-framework.md.
//
// Known gaps, accepted for now:
//   - request.received is published inside Land, an RPC. If Land records
//     accepted but the publish fails, no later status announces the receipt.
//   - A finished status is announced again whenever its log is redelivered or
//     resent, so a failed publish repairs itself; a copy that arrives after the
//     queue forgot the id reaches hooks twice. That follows a failure: an
//     orchestrator repair resend, a late log redelivery, or a retry after some
//     of a stack's events were published, which repeats those on every retry.
//   - Order holds within a request's partition, but a receipt waiting to retry
//     does not hold back the finish, so a hook can see the finish first.
//   - The queue drops a repeated event id only until the first copy is consumed
//     and collected, seconds later.
//   - A request.failed payload is what the summary says when the event is
//     published. When a later copy of the finish fills in details the first
//     lacked, its event keeps the same id, so hooks only see them if the queue
//     forgot the first. Repair resends carry what their caller knows, which
//     makes this rare.
package hookevent

import (
	"crypto/sha256"
	"fmt"
	"strconv"
	"unicode/utf8"

	basehook "github.com/uber/submitqueue/api/base/hook"
	"github.com/uber/submitqueue/submitqueue/entity"
	"google.golang.org/protobuf/types/known/structpb"
)

// Source is reported on every hook event SubmitQueue publishes. A consumer
// serving several domains matches on it to recognize SubmitQueue's events.
const Source = "submitqueue"

// Type is the event type a consumer filters on.
type Type string

const (
	// TypeRequestReceived announces that the request named in the payload has
	// left the internal accepting status and is visible to users. It carries no
	// verdict: the request has not been validated yet.
	TypeRequestReceived Type = "request.received"
	// TypeRequestLanded announces that the request named in the payload landed.
	TypeRequestLanded Type = "request.landed"
	// TypeRequestFailed announces that the request named in the payload ended in
	// error. The request's summary carries the reason.
	TypeRequestFailed Type = "request.failed"
	// TypeRequestCancelled announces that the request named in the payload was
	// cancelled before it landed.
	TypeRequestCancelled Type = "request.cancelled"
	// TypeRequestStatusChanged announces that the request named in the payload
	// moved to the pipeline status in the payload. It is published at most once
	// per request, change and status.
	TypeRequestStatusChanged Type = "request.status_changed"
	// TypeRequestBuild reports a BuildEvent of one build verifying a speculation
	// path of a batch. Unlike the request events it is one event per build, and
	// its payload lists every request in the batch with its changes.
	TypeRequestBuild Type = "request.build"
)

// Payload keys. The failure keys appear only on request.failed, and only when
// the request has a value for them.
const (
	// PayloadKeyQueue holds the request's queue.
	PayloadKeyQueue = "queue"
	// PayloadKeyRequestID holds the request id, unique within its queue.
	PayloadKeyRequestID = "request_id"
	// PayloadKeyChangeURI holds the URI of the change the event is about.
	PayloadKeyChangeURI = "change_uri"
	// PayloadKeyFailureCategory holds the failure's entity.FailureCategory.
	PayloadKeyFailureCategory = "failure_category"
	// PayloadKeyFailureReason holds the failure's reason, cut to maxFailureReasonRunes.
	PayloadKeyFailureReason = "failure_reason"
	// PayloadKeyDuplicateOf holds the id of the in-flight request a duplicate repeats.
	PayloadKeyDuplicateOf = "duplicate_of"
	// PayloadKeyConflictingFiles holds a merge conflict's paths, one per line
	// (see entity.SplitConflictingFiles), at most entity.MaxConflictingFiles.
	PayloadKeyConflictingFiles = "conflicting_files"
	// PayloadKeyStage holds, on request.failed and request.cancelled, the pipeline
	// status the request was in when it finished (see entity.RequestLogMetadataKeyStage).
	PayloadKeyStage = "stage"
	// PayloadKeyStatus holds, on request.status_changed, the status the request moved to.
	PayloadKeyStatus = "status"
	// PayloadKeyBuildEvent holds, on request.build, the BuildEvent.
	PayloadKeyBuildEvent = "build_event"
	// PayloadKeyBatchID, PayloadKeyBuildID, PayloadKeyPathID, PayloadKeyAttempt
	// and PayloadKeyBuildURL hold, on request.build, the batch, the runner's build
	// id, the speculation path, the path's attempt and, when the runner reports
	// one, the build's URL.
	PayloadKeyBatchID  = "batch_id"
	PayloadKeyBuildID  = "build_id"
	PayloadKeyPathID   = "path_id"
	PayloadKeyAttempt  = "attempt"
	PayloadKeyBuildURL = "build_url"
	// PayloadKeyCancelledBy holds, on a cancelled request.build, who stopped the
	// build: CancelledBySubmitQueue, or absent when the runner reported it.
	PayloadKeyCancelledBy = "cancelled_by"
	// PayloadKeyRequests holds, on request.build, a list with one struct per
	// request the build applies (see Build.Requests): its id under
	// PayloadKeyRequestID and its change URIs under PayloadKeyChangeURIs.
	PayloadKeyRequests   = "requests"
	PayloadKeyChangeURIs = "change_uris"
)

// BuildEvent is the moment in a build's life a request.build event reports.
type BuildEvent string

const (
	// BuildEventScheduled reports that SubmitQueue triggered the build.
	BuildEventScheduled BuildEvent = "scheduled"
	// BuildEventStarted reports that the runner first reported the build
	// running. A build seen finished before it was seen running has none.
	BuildEventStarted BuildEvent = "started"
	// BuildEventSucceeded, BuildEventFailed and BuildEventCancelled report how
	// the build finished.
	BuildEventSucceeded BuildEvent = "succeeded"
	BuildEventFailed    BuildEvent = "failed"
	BuildEventCancelled BuildEvent = "cancelled"
)

// CancelledBySubmitQueue is PayloadKeyCancelledBy's value when SubmitQueue
// stopped the build because nothing wanted it any more.
const CancelledBySubmitQueue = "submitqueue"

// Build is what a request.build event says about its build.
type Build struct {
	Queue   string
	BatchID string
	// ID is the runner's build id.
	ID      string
	PathID  string
	Attempt int
	// URL is the build's web address, when the runner reports one.
	URL string
	// CancelledBy is set on a cancelled build SubmitQueue stopped.
	CancelledBy string
	// Requests are the requests the build applies, each with its change URIs:
	// those of the batches its path assumes land, in queue order, then the
	// batch's own.
	Requests []BuildRequest
}

// BuildRequest is one request a build verifies.
type BuildRequest struct {
	ID         string
	ChangeURIs []string
}

// failureMetadataPayloadKeys maps the summary metadata a failed payload may carry
// to its payload key. Anything else in the metadata, such as dead-letter
// diagnostics, stays out of hook events.
var failureMetadataPayloadKeys = map[string]string{
	entity.RequestLogMetadataKeyFailureCategory:  PayloadKeyFailureCategory,
	entity.RequestLogMetadataKeyDuplicateOf:      PayloadKeyDuplicateOf,
	entity.RequestLogMetadataKeyConflictingFiles: PayloadKeyConflictingFiles,
}

// maxFailureReasonRunes bounds a failure reason in a payload. A reason can be
// long free text from a validator or a merge backend; the bound keeps enough of
// a merge backend's command output for a hook to show the author.
const maxFailureReasonRunes = 8192

// finishedTypeByStatus maps each finished status that has an event to its type.
var finishedTypeByStatus = map[entity.RequestStatus]Type{
	entity.RequestStatusLanded:    TypeRequestLanded,
	entity.RequestStatusError:     TypeRequestFailed,
	entity.RequestStatusCancelled: TypeRequestCancelled,
}

// pipelineStatuses are the statuses request.status_changed announces: the
// pipeline's progress between receipt and finish.
var pipelineStatuses = map[entity.RequestStatus]bool{
	entity.RequestStatusValidating:  true,
	entity.RequestStatusValidated:   true,
	entity.RequestStatusBatching:    true,
	entity.RequestStatusBatched:     true,
	entity.RequestStatusSpeculating: true,
	entity.RequestStatusSpeculated:  true,
	entity.RequestStatusLanding:     true,
}

// NewRequestReceived builds the events announcing that summary's request was
// received, one per change. A request is received once, so the ids carry version
// 0 and every republish for the same request mints the same ids.
func NewRequestReceived(summary entity.RequestSummary) []*basehook.HookEvent {
	return newRequestEvents(TypeRequestReceived, summary, 0, summary.ReceivedAtMs)
}

// NewRequestFinished builds the events announcing summary's finished status, one
// per change, and none for a status that has no event. The ids carry
// summary.RequestVersion, so a status the summary restates mints the same ids and
// a later finished status the summary moves to mints new ones.
func NewRequestFinished(summary entity.RequestSummary) []*basehook.HookEvent {
	eventType, ok := finishedTypeByStatus[summary.Status]
	if !ok {
		return nil
	}
	return newRequestEvents(eventType, summary, summary.RequestVersion, summary.StatusTimestampMs)
}

// NewRequestStatusChanged builds the events announcing that summary's request
// moved to its current status, one per change, and none unless that status is a
// pipeline status. A request enters each pipeline status once, so the ids name
// the status and carry version 0: every republish of the same move mints the
// same ids.
func NewRequestStatusChanged(summary entity.RequestSummary) []*basehook.HookEvent {
	if !pipelineStatuses[summary.Status] {
		return nil
	}
	return newRequestEvents(TypeRequestStatusChanged, summary, 0, summary.StatusTimestampMs)
}

// NewBuild builds the event reporting event for build. A build passes each
// event once, so the id names the build and the event, and a republish after a
// failure mints the same id.
func NewBuild(build Build, event BuildEvent, timestampMs int64) *basehook.HookEvent {
	requests := make([]*structpb.Value, 0, len(build.Requests))
	for _, request := range build.Requests {
		uris := make([]*structpb.Value, 0, len(request.ChangeURIs))
		for _, uri := range request.ChangeURIs {
			uris = append(uris, structpb.NewStringValue(uri))
		}
		requests = append(requests, structpb.NewStructValue(&structpb.Struct{Fields: map[string]*structpb.Value{
			PayloadKeyRequestID:  structpb.NewStringValue(request.ID),
			PayloadKeyChangeURIs: structpb.NewListValue(&structpb.ListValue{Values: uris}),
		}}))
	}
	fields := map[string]*structpb.Value{
		PayloadKeyQueue:      structpb.NewStringValue(build.Queue),
		PayloadKeyBuildEvent: structpb.NewStringValue(string(event)),
		PayloadKeyBatchID:    structpb.NewStringValue(build.BatchID),
		PayloadKeyBuildID:    structpb.NewStringValue(build.ID),
		PayloadKeyPathID:     structpb.NewStringValue(build.PathID),
		PayloadKeyAttempt:    structpb.NewStringValue(strconv.Itoa(build.Attempt)),
		PayloadKeyRequests:   structpb.NewListValue(&structpb.ListValue{Values: requests}),
	}
	if build.URL != "" {
		fields[PayloadKeyBuildURL] = structpb.NewStringValue(build.URL)
	}
	if build.CancelledBy != "" {
		fields[PayloadKeyCancelledBy] = structpb.NewStringValue(build.CancelledBy)
	}
	return &basehook.HookEvent{
		Id:          basehook.NewUnversionedEventID(Source, string(TypeRequestBuild), buildSubject(build.Queue, build.ID), string(event), 0),
		Source:      Source,
		Type:        string(TypeRequestBuild),
		TimestampMs: timestampMs,
		Payload:     &structpb.Struct{Fields: fields},
	}
}

func newRequestEvents(eventType Type, summary entity.RequestSummary, version int32, timestampMs int64) []*basehook.HookEvent {
	events := make([]*basehook.HookEvent, 0, len(summary.ChangeURIs))
	for _, uri := range summary.ChangeURIs {
		fields := map[string]*structpb.Value{
			PayloadKeyQueue:     structpb.NewStringValue(summary.Queue),
			PayloadKeyRequestID: structpb.NewStringValue(summary.RequestID),
			PayloadKeyChangeURI: structpb.NewStringValue(uri),
		}
		subject := changeSubject(summary, uri)
		switch eventType {
		case TypeRequestFailed:
			addFailureFields(fields, summary)
			addStage(fields, summary)
		case TypeRequestCancelled:
			addStage(fields, summary)
		case TypeRequestStatusChanged:
			fields[PayloadKeyStatus] = structpb.NewStringValue(string(summary.Status))
			// Statuses never contain the id separator.
			subject += "." + string(summary.Status)
		}
		events = append(events, &basehook.HookEvent{
			Id:          basehook.NewEventID(Source, string(eventType), subject, version),
			Source:      Source,
			Type:        string(eventType),
			TimestampMs: timestampMs,
			Version:     version,
			Payload:     &structpb.Struct{Fields: fields},
		})
	}
	return events
}

// addFailureFields copies the reason and the allowlisted failure metadata, never
// the rest of the summary's metadata, which can hold internal diagnostics.
func addFailureFields(fields map[string]*structpb.Value, summary entity.RequestSummary) {
	for metadataKey, payloadKey := range failureMetadataPayloadKeys {
		if value := summary.Metadata[metadataKey]; value != "" {
			fields[payloadKey] = structpb.NewStringValue(value)
		}
	}
	if summary.LastError != "" {
		fields[PayloadKeyFailureReason] = structpb.NewStringValue(truncateRunes(summary.LastError, maxFailureReasonRunes))
	}
}

func addStage(fields map[string]*structpb.Value, summary entity.RequestSummary) {
	if stage := summary.Metadata[entity.RequestLogMetadataKeyStage]; stage != "" {
		fields[PayloadKeyStage] = structpb.NewStringValue(stage)
	}
}

func truncateRunes(text string, max int) string {
	if utf8.RuneCountInString(text) <= max {
		return text
	}
	runes := []rune(text)
	return string(runes[:max-1]) + "…"
}

// changeSubject identifies one change of a request across queues. Request IDs
// are only unique within a queue, and queue names and URIs contain the id
// separator, so every part is length-prefixed and hashed into one separator-free
// component.
// buildSubject names a build within its queue, as changeSubject names a change.
func buildSubject(queue, buildID string) string {
	identity := fmt.Sprintf("%d:%s%d:%s", len(queue), queue, len(buildID), buildID)
	return fmt.Sprintf("%x", sha256.Sum256([]byte(identity)))
}

func changeSubject(summary entity.RequestSummary, uri string) string {
	identity := fmt.Sprintf("%d:%s%d:%s%d:%s", len(summary.Queue), summary.Queue, len(summary.RequestID), summary.RequestID, len(uri), uri)
	return fmt.Sprintf("%x", sha256.Sum256([]byte(identity)))
}
