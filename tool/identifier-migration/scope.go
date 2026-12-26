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

package main

import (
	"github.com/uber/submitqueue/platform/base/identifier"
	"github.com/uber/submitqueue/submitqueue/entity"
)

type columnWidth struct {
	name  string
	width int
}

var (
	queue     = columnWidth{"queue", identifier.MaxQueueNameLength}
	queueName = columnWidth{"name", identifier.MaxQueueNameLength}
	requestPK = columnWidth{"id", entity.MaxRequestIDLength}
	batchPK   = columnWidth{"id", entity.MaxBatchIDLength}
	requestID = columnWidth{"request_id", entity.MaxRequestIDLength}
	batchID   = columnWidth{"batch_id", entity.MaxBatchIDLength}
	batchHead = columnWidth{"head", entity.MaxBatchIDLength}
)

type migrationTable struct {
	name    string
	columns []columnWidth
}

var scopes = map[string][]migrationTable{
	"counter": {
		{"counter", []columnWidth{queue}},
	},
	"gateway": {
		{"change_uri_request_mapping", []columnWidth{queue, requestID}},
		{"request_log", []columnWidth{queue, requestID}},
		{"request_receipt", []columnWidth{queue, requestID}},
		{"request_summary", []columnWidth{queue, requestID}},
		{"request_summary_by_queue", []columnWidth{queue, requestID}},
	},
	"orchestrator": {
		{"batch", []columnWidth{queue, batchPK}},
		{"batch_dependent", []columnWidth{queue, batchID}},
		{"build", []columnWidth{queue, batchID}},
		{"change", []columnWidth{requestID, queue}},
		{"path_build", []columnWidth{queue}},
		{"queue_batch_state", []columnWidth{queue, batchID}},
		{"request", []columnWidth{queue, requestPK}},
		{"request_batch", []columnWidth{queue, requestID, batchID}},
		{"speculation_path_set", []columnWidth{queue, batchHead}},
	},
	"stovepipe": {
		{"active_request", []columnWidth{queue}},
		{"broken_project", []columnWidth{queue}},
		{"build", []columnWidth{queue}},
		{"build_issue", []columnWidth{queue}},
		{"fix_report", []columnWidth{queue}},
		{"fix_request", []columnWidth{queue}},
		{"fix_summary", []columnWidth{queue}},
		{"fix_tracking_state", []columnWidth{queue}},
		{"issue_log", []columnWidth{queue}},
		{"issue_log_by_acceptance", []columnWidth{queue}},
		{"issue_repair", []columnWidth{queue}},
		{"issue_state", []columnWidth{queue}},
		{"issue_summary", []columnWidth{queue}},
		{"issue_tracking", []columnWidth{queue}},
		{"open_issue", []columnWidth{queue}},
		{"project_fact_by_degree", []columnWidth{queue}},
		{"project_log", []columnWidth{queue}},
		{"project_log_by_acceptance", []columnWidth{queue}},
		{"project_summary", []columnWidth{queue}},
		{"project_tracking", []columnWidth{queue}},
		{"queue", []columnWidth{queueName}},
		{"queue_log", []columnWidth{queue}},
		{"queue_summary", []columnWidth{queue}},
		{"request", []columnWidth{queue}},
		{"request_acceptance", []columnWidth{queue}},
		{"request_issue_summary", []columnWidth{queue}},
		{"request_issues_by_project", []columnWidth{queue}},
		{"request_log", []columnWidth{queue}},
		{"request_projects_by_issue", []columnWidth{queue}},
		{"request_summary", []columnWidth{queue}},
		{"request_uri", []columnWidth{queue}},
		{"validation_fact", []columnWidth{queue}},
	},
	"tango": {
		{"target_dictionary", []columnWidth{queue}},
		{"target_signature", []columnWidth{queue, batchID}},
	},
}
