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

// Package urimigration builds and verifies a replacement URI membership table.
// It never changes the live table or performs cutover; see README.md for maintenance fencing.
package urimigration

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/uber/submitqueue/platform/base/change"
	baseid "github.com/uber/submitqueue/platform/base/id"
	"github.com/uber/submitqueue/submitqueue/entity"
	"github.com/uber/submitqueue/submitqueue/gateway/extension/storage/mysql/schema"
)

// StagingTable is the temporary replacement; only one membership table remains live after cutover.
const StagingTable = "change_uri_request_mapping_next"

// Migrator is scoped to one connection pool and the integration's pure identity registry.
type Migrator struct {
	db     *sql.DB
	parser change.URIParser
}

// New binds the migrator without issuing SQL or accessing external metadata.
func New(db *sql.DB, parser change.URIParser) (*Migrator, error) {
	if db == nil || parser == nil {
		return nil, fmt.Errorf("migration requires database and identity parser")
	}
	return &Migrator{db: db, parser: parser}, nil
}

// Progress identifies the next immutable request-key boundary for an idempotent rerun.
type Progress struct {
	// Queue is the exact queue name covered by the batch.
	Queue string `json:"queue"`
	// AfterRequestID is the last completed source request in source primary-key string order.
	AfterRequestID string `json:"after_request_id"`
	// Scanned is the number of source summaries examined in this batch.
	Scanned int `json:"scanned"`
	// Memberships is the number of memberships checked or written, including existing rows.
	Memberships int `json:"memberships"`
	// Done indicates that this batch reached the end observed at the time of its scan.
	Done bool `json:"done"`
}

type summary struct {
	queue, id string
	uris      []string
	received  int64
	status    entity.RequestStatus
}

// Prepare creates the canonical staging schema only; existing staging tables are not upgraded.
func (m *Migrator) Prepare(ctx context.Context) error {
	ddl := strings.Replace(schema.ChangeURIMapping(), "CREATE TABLE IF NOT EXISTS change_uri_request_mapping (", "CREATE TABLE IF NOT EXISTS "+StagingTable+" (", 1)
	if _, err := m.db.ExecContext(ctx, ddl); err != nil {
		return fmt.Errorf("create staging table: %w", err)
	}
	return m.validateStagingSchema(ctx)
}

// Batch audits one bounded source page and optionally writes only staging memberships.
// Live writers are allowed for audit, but its result is not a cutover certificate.
func (m *Migrator) Batch(ctx context.Context, queue, after string, limit int, write bool) (Progress, error) {
	progress := Progress{Queue: queue, AfterRequestID: after}
	if queue == "" || limit < 1 || limit > 1000 {
		return progress, fmt.Errorf("batch requires a queue and limit in 1..1000")
	}
	if write {
		if err := m.validateStagingSchema(ctx); err != nil {
			return progress, err
		}
	}
	sources, err := m.readSummaries(ctx, queue, after, limit)
	if err != nil {
		return progress, err
	}
	for _, source := range sources {
		memberships, err := m.memberships(source)
		if err != nil {
			return progress, err
		}
		if write {
			for _, identity := range memberships {
				// No source writes or cross-record transaction: retries revisit the last whole summary.
				_, err := m.db.ExecContext(ctx, `INSERT INTO change_uri_request_mapping_next (queue, review_uri, change_uri, received_at_ms, request_id) VALUES (?, ?, ?, ?, ?) ON DUPLICATE KEY UPDATE request_id = VALUES(request_id)`, queue, identity.ReviewURI(), identity.ChangeURI(), source.received, source.id)
				if err != nil {
					return progress, fmt.Errorf("backfill queue=%q request=%q: %w", queue, source.id, err)
				}
			}
		}
		progress.Scanned++
		progress.Memberships += len(memberships)
		progress.AfterRequestID = source.id
	}
	progress.Done = len(sources) < limit
	return progress, nil
}

func (m *Migrator) readSummaries(ctx context.Context, queue, after string, limit int) ([]summary, error) {
	query := `SELECT queue, request_id, change_uris, received_at_ms, status FROM request_summary WHERE queue = ? ORDER BY request_id LIMIT ?`
	args := []any{queue, limit}
	if after != "" {
		query = `SELECT queue, request_id, change_uris, received_at_ms, status FROM request_summary WHERE queue = ? AND request_id > ? ORDER BY request_id LIMIT ?`
		args = []any{queue, after, limit}
	}
	rows, err := m.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("scan source summaries queue=%q: %w", queue, err)
	}
	defer rows.Close()
	sources := make([]summary, 0)
	for rows.Next() {
		source, err := scanSummary(rows)
		if err != nil {
			return nil, err
		}
		if source.queue != queue {
			return nil, fmt.Errorf("legacy queue collation conflates %q and %q", queue, source.queue)
		}
		sources = append(sources, source)
	}
	return sources, rows.Err()
}

type rowScanner interface{ Scan(...any) error }

func scanSummary(row rowScanner) (summary, error) {
	var source summary
	var raw []byte
	if err := row.Scan(&source.queue, &source.id, &raw, &source.received, &source.status); err != nil {
		return source, err
	}
	if err := json.Unmarshal(raw, &source.uris); err != nil {
		return source, fmt.Errorf("invalid stored Change envelope queue=%q request=%q: %w", source.queue, source.id, err)
	}
	return source, nil
}

func (m *Migrator) memberships(source summary) ([]change.Identity, error) {
	parsed, err := change.ParseIdentities(change.Change{URIs: source.uris}, m.parser)
	if err != nil {
		return nil, fmt.Errorf("invalid legacy identity queue=%q request=%q: %w", source.queue, source.id, err)
	}
	if source.received <= 0 || baseid.Validate(source.id) != nil || source.status == entity.RequestStatusUnknown {
		return nil, fmt.Errorf("invalid legacy receipt queue=%q request=%q", source.queue, source.id)
	}
	for _, identity := range parsed {
		if err := entity.ValidateRequestURILengths(identity.ReviewURI(), identity.ChangeURI()); err != nil {
			return nil, fmt.Errorf("invalid legacy key queue=%q request=%q: %w", source.queue, source.id, err)
		}
	}
	if source.status == entity.RequestStatusAccepting {
		return nil, nil
	}
	return parsed, nil
}
