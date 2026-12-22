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

package mysql

import (
	"database/sql"
	"fmt"

	_ "github.com/go-sql-driver/mysql"
	"github.com/uber-go/tally"
	"github.com/uber/submitqueue/stovepipe/extension/storage"
)

// Storage is the MySQL storage backend. It owns the shared connection pool and
// binds queue-scoped store aggregates over the shared tables on demand via For.
// The wiring layer adapts For into the storage.Factory seam; per-queue backend
// routing stays a host decision.
type Storage struct {
	db    *sql.DB
	scope tally.Scope
}

// NewStorage creates a new MySQL storage backend over the given connection pool.
func NewStorage(db *sql.DB, scope tally.Scope) (*Storage, error) {
	return &Storage{db: db, scope: scope}, nil
}

// For returns the queue-scoped store aggregate bound to queueName over the
// shared pool. Every store the aggregate hands back reads and writes only that
// queue's records and tags its metrics with queue=queueName.
func (s *Storage) For(queueName string) (storage.Storage, error) {
	if queueName == "" {
		return nil, fmt.Errorf("queue name must not be empty")
	}
	queueScope := s.scope.Tagged(map[string]string{"queue": queueName})
	return &mysqlStorage{
		activeRequestStore:          NewActiveRequestStore(s.db, queueScope.SubScope("active_request_store"), queueName),
		issueRepairStore:            NewIssueRepairStore(s.db, queueName),
		fixReportStore:              &fixReportStore{db: s.db, queue: queueName},
		requestStore:                NewRequestStore(s.db, queueScope.SubScope("request_store"), queueName),
		requestURIStore:             NewRequestURIStore(s.db, queueScope.SubScope("request_uri_store"), queueName),
		requestLogStore:             NewRequestLogStore(s.db, queueScope.SubScope("request_log_store"), queueName),
		fixSummaryStore:             NewFixSummaryStore(s.db, queueScope.SubScope("fix_summary_store"), queueName),
		requestSummaryStore:         NewRequestSummaryStore(s.db, queueScope.SubScope("request_summary_store"), queueName),
		requestAcceptanceStore:      NewRequestAcceptanceStore(s.db, queueScope.SubScope("request_acceptance_store"), queueName),
		queueSummaryStore:           NewQueueSummaryStore(s.db, queueScope.SubScope("queue_summary_store"), queueName),
		queueLogStore:               NewQueueLogStore(s.db, queueScope.SubScope("queue_log_store"), queueName),
		queueStore:                  NewQueueStore(s.db, queueScope.SubScope("queue_store"), queueName),
		buildStore:                  NewBuildStore(s.db, queueScope.SubScope("build_store"), queueName),
		buildIssueStore:             NewBuildIssueStore(s.db, queueScope.SubScope("build_issue_store"), queueName),
		requestIssueSummaryStore:    NewRequestIssueSummaryStore(s.db, queueScope.SubScope("request_issue_summary_store"), queueName),
		issueStateStore:             NewIssueStateStore(s.db, queueScope.SubScope("issue_state_store"), queueName),
		issueLogByAcceptanceStore:   NewIssueLogByAcceptanceStore(s.db, queueScope.SubScope("issue_log_by_acceptance_store"), queueName),
		issueLogStore:               NewIssueLogStore(s.db, queueScope.SubScope("issue_log_store"), queueName),
		issueSummaryStore:           NewIssueSummaryStore(s.db, queueScope.SubScope("issue_summary_store"), queueName),
		openIssueStore:              NewOpenIssueStore(s.db, queueScope.SubScope("open_issue_store"), queueName),
		issueTrackingStore:          NewIssueTrackingStore(s.db, queueScope.SubScope("issue_tracking_store"), queueName),
		validationFactStore:         NewValidationFactStore(s.db, queueScope.SubScope("validation_fact_store"), queueName),
		greenProjectStore:           NewGreenProjectStore(s.db, queueScope.SubScope("green_project_store"), queueName),
		projectFactByDegreeStore:    NewProjectFactByDegreeStore(s.db, queueScope.SubScope("project_fact_by_degree_store"), queueName),
		requestProjectsByIssueStore: NewRequestProjectsByIssueStore(s.db, queueScope.SubScope("request_projects_by_issue_store"), queueName),
		requestIssuesByProjectStore: NewRequestIssuesByProjectStore(s.db, queueScope.SubScope("request_issues_by_project_store"), queueName),
		projectLogStore:             NewProjectLogStore(s.db, queueScope.SubScope("project_log_store"), queueName),
		projectLogByAcceptanceStore: NewProjectLogByAcceptanceStore(s.db, queueScope.SubScope("project_log_by_acceptance_store"), queueName),
		projectSummaryStore:         NewProjectSummaryStore(s.db, queueScope.SubScope("project_summary_store"), queueName),
		brokenProjectStore:          NewBrokenProjectStore(s.db, queueScope.SubScope("broken_project_store"), queueName),
		projectTrackingStore:        NewProjectTrackingStore(s.db, queueScope.SubScope("project_tracking_store"), queueName),
	}, nil
}

// Close closes the underlying database connection.
func (s *Storage) Close() error {
	return s.db.Close()
}

// mysqlStorage is the queue-scoped store aggregate returned by For.
type mysqlStorage struct {
	activeRequestStore          storage.ActiveRequestStore
	issueRepairStore            storage.IssueRepairStore
	fixReportStore              storage.FixReportStore
	requestStore                storage.RequestStore
	requestURIStore             storage.RequestURIStore
	requestLogStore             storage.RequestLogStore
	fixSummaryStore             storage.FixSummaryStore
	requestSummaryStore         storage.RequestSummaryStore
	requestAcceptanceStore      storage.RequestAcceptanceStore
	queueStore                  storage.QueueStore
	queueSummaryStore           storage.QueueSummaryStore
	queueLogStore               storage.QueueLogStore
	buildStore                  storage.BuildStore
	buildIssueStore             storage.BuildIssueStore
	requestIssueSummaryStore    storage.RequestIssueSummaryStore
	issueStateStore             storage.IssueStateStore
	issueLogByAcceptanceStore   storage.IssueLogByAcceptanceStore
	issueLogStore               storage.IssueLogStore
	issueSummaryStore           storage.IssueSummaryStore
	openIssueStore              storage.OpenIssueStore
	issueTrackingStore          storage.IssueTrackingStore
	validationFactStore         storage.ValidationFactStore
	greenProjectStore           storage.GreenProjectStore
	projectFactByDegreeStore    storage.ProjectFactByDegreeStore
	requestProjectsByIssueStore storage.RequestProjectsByIssueStore
	requestIssuesByProjectStore storage.RequestIssuesByProjectStore
	projectLogStore             storage.ProjectLogStore
	projectLogByAcceptanceStore storage.ProjectLogByAcceptanceStore
	projectSummaryStore         storage.ProjectSummaryStore
	brokenProjectStore          storage.BrokenProjectStore
	projectTrackingStore        storage.ProjectTrackingStore
}

func (s *mysqlStorage) GetActiveRequestStore() storage.ActiveRequestStore {
	return s.activeRequestStore
}

// Verify mysqlStorage implements the queue-scoped aggregate at compile time.
var _ storage.Storage = (*mysqlStorage)(nil)

// GetRequestStore returns the MySQL-backed RequestStore.
func (f *mysqlStorage) GetRequestStore() storage.RequestStore {
	return f.requestStore
}

// GetRequestURIStore returns the MySQL-backed RequestURIStore.
func (f *mysqlStorage) GetRequestURIStore() storage.RequestURIStore {
	return f.requestURIStore
}

// GetRequestLogStore returns the MySQL-backed RequestLogStore.
func (f *mysqlStorage) GetRequestLogStore() storage.RequestLogStore {
	return f.requestLogStore
}

// GetFixSummaryStore returns the MySQL-backed fix milestone store.
func (f *mysqlStorage) GetFixSummaryStore() storage.FixSummaryStore {
	return f.fixSummaryStore
}

// GetRequestSummaryStore returns the MySQL-backed RequestSummaryStore.
func (f *mysqlStorage) GetRequestSummaryStore() storage.RequestSummaryStore {
	return f.requestSummaryStore
}

// GetRequestAcceptanceStore returns the MySQL-backed RequestAcceptanceStore.
func (f *mysqlStorage) GetRequestAcceptanceStore() storage.RequestAcceptanceStore {
	return f.requestAcceptanceStore
}

// GetQueueStore returns the MySQL-backed QueueStore.
func (f *mysqlStorage) GetQueueStore() storage.QueueStore {
	return f.queueStore
}

// GetBuildStore returns the MySQL-backed BuildStore.
func (f *mysqlStorage) GetBuildStore() storage.BuildStore {
	return f.buildStore
}

// GetValidationFactStore returns the MySQL-backed ValidationFactStore.
func (f *mysqlStorage) GetValidationFactStore() storage.ValidationFactStore {
	return f.validationFactStore
}

func (f *mysqlStorage) GetGreenProjectStore() storage.GreenProjectStore {
	return f.greenProjectStore
}

func (f *mysqlStorage) GetProjectFactByDegreeStore() storage.ProjectFactByDegreeStore {
	return f.projectFactByDegreeStore
}

func (f *mysqlStorage) GetRequestProjectsByIssueStore() storage.RequestProjectsByIssueStore {
	return f.requestProjectsByIssueStore
}

func (f *mysqlStorage) GetRequestIssuesByProjectStore() storage.RequestIssuesByProjectStore {
	return f.requestIssuesByProjectStore
}

func (f *mysqlStorage) GetQueueSummaryStore() storage.QueueSummaryStore { return f.queueSummaryStore }

func (f *mysqlStorage) GetQueueLogStore() storage.QueueLogStore {
	return f.queueLogStore
}

func (f *mysqlStorage) GetBuildIssueStore() storage.BuildIssueStore {
	return f.buildIssueStore
}

func (f *mysqlStorage) GetIssueRepairStore() storage.IssueRepairStore {
	return f.issueRepairStore
}

func (f *mysqlStorage) GetIssueStateStore() storage.IssueStateStore {
	return f.issueStateStore
}

func (f *mysqlStorage) GetIssueLogStore() storage.IssueLogStore {
	return f.issueLogStore
}

func (f *mysqlStorage) GetIssueSummaryStore() storage.IssueSummaryStore {
	return f.issueSummaryStore
}

func (f *mysqlStorage) GetOpenIssueStore() storage.OpenIssueStore {
	return f.openIssueStore
}

func (f *mysqlStorage) GetIssueTrackingStore() storage.IssueTrackingStore {
	return f.issueTrackingStore
}

func (f *mysqlStorage) GetRequestIssueSummaryStore() storage.RequestIssueSummaryStore {
	return f.requestIssueSummaryStore
}

func (f *mysqlStorage) GetFixReportStore() storage.FixReportStore {
	return f.fixReportStore
}

func (f *mysqlStorage) GetProjectLogStore() storage.ProjectLogStore {
	return f.projectLogStore
}

func (f *mysqlStorage) GetProjectLogByAcceptanceStore() storage.ProjectLogByAcceptanceStore {
	return f.projectLogByAcceptanceStore
}

func (f *mysqlStorage) GetProjectSummaryStore() storage.ProjectSummaryStore {
	return f.projectSummaryStore
}

func (f *mysqlStorage) GetBrokenProjectStore() storage.BrokenProjectStore {
	return f.brokenProjectStore
}

func (f *mysqlStorage) GetProjectTrackingStore() storage.ProjectTrackingStore {
	return f.projectTrackingStore
}

func (f *mysqlStorage) GetIssueLogByAcceptanceStore() storage.IssueLogByAcceptanceStore {
	return f.issueLogByAcceptanceStore
}
