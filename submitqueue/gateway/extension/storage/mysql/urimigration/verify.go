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

package urimigration

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"

	"github.com/uber/submitqueue/platform/base/change"
	"github.com/uber/submitqueue/submitqueue/entity"
)

// AuditLegacy checks existing exact memberships without changing source or staging data.
// Unknown, orphaned or byte-mismatched legacy keys are errors rather than skipped rows.
func (m *Migrator) AuditLegacy(ctx context.Context, queue string) error {
	if queue == "" {
		return fmt.Errorf("legacy audit requires a queue")
	}
	var uri, id string
	var received int64
	for {
		query := `SELECT queue, change_uri, received_at_ms, request_id FROM change_uri_request_mapping WHERE queue = ? ORDER BY change_uri, received_at_ms, request_id LIMIT 100`
		args := []any{queue}
		if uri != "" {
			query = `SELECT queue, change_uri, received_at_ms, request_id FROM change_uri_request_mapping WHERE queue = ? AND (change_uri > ? OR (change_uri = ? AND received_at_ms > ?) OR (change_uri = ? AND received_at_ms = ? AND request_id > ?)) ORDER BY change_uri, received_at_ms, request_id LIMIT 100`
			args = []any{queue, uri, uri, received, uri, received, id}
		}
		rows, err := m.db.QueryContext(ctx, query, args...)
		if err != nil {
			return fmt.Errorf("scan legacy mappings: %w", err)
		}
		batch := make([]entity.RequestURI, 0)
		for rows.Next() {
			var mapping entity.RequestURI
			if err := rows.Scan(&mapping.Queue, &mapping.ChangeURI, &mapping.ReceivedAtMs, &mapping.RequestID); err != nil {
				rows.Close()
				return err
			}
			if mapping.Queue != queue {
				rows.Close()
				return fmt.Errorf("legacy mapping queue byte mismatch")
			}
			batch = append(batch, mapping)
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return err
		}
		for _, mapping := range batch {
			original := mapping.ChangeURI
			if _, err := change.ParseIdentities(change.Change{URIs: []string{original}}, m.parser); err != nil {
				return fmt.Errorf("invalid legacy mapping queue=%q request=%q: %w", queue, mapping.RequestID, err)
			}
			source, err := m.loadSummary(ctx, queue, mapping.RequestID)
			if err != nil {
				return err
			}
			if source.status == entity.RequestStatusAccepting || source.received != mapping.ReceivedAtMs || !slices.Contains(source.uris, original) {
				return fmt.Errorf("legacy exact mapping disagrees with summary queue=%q request=%q", queue, mapping.RequestID)
			}
			uri, id, received = original, mapping.RequestID, mapping.ReceivedAtMs
		}
		if len(batch) < 100 {
			return nil
		}
	}
}

func (m *Migrator) loadSummary(ctx context.Context, queue, id string) (summary, error) {
	source, err := scanSummary(m.db.QueryRowContext(ctx, `SELECT queue, request_id, change_uris, received_at_ms, status FROM request_summary WHERE queue = ? AND request_id = ?`, queue, id))
	if err != nil {
		return source, fmt.Errorf("load source queue=%q request=%q: %w", queue, id, err)
	}
	if source.queue != queue || source.id != id {
		return source, fmt.Errorf("legacy summary identity byte mismatch")
	}
	return source, nil
}

// VerifyAll validates the canonical staging schema and every queue in the shard.
// It requires a writer-drained maintenance window, including when the shard is empty.
func (m *Migrator) VerifyAll(ctx context.Context) ([]string, error) {
	if err := m.validateStagingSchema(ctx); err != nil {
		return nil, err
	}
	queues, err := m.Queues(ctx)
	if err != nil {
		return nil, err
	}
	for _, queue := range queues {
		if err := m.Verify(ctx, queue); err != nil {
			return nil, err
		}
	}
	return queues, nil
}

// Verify checks both directions against all source summaries and existing legacy mappings.
// It requires a writer-drained maintenance window; a concurrent write invalidates its certificate.
func (m *Migrator) Verify(ctx context.Context, queue string) error {
	if err := m.validateStagingSchema(ctx); err != nil {
		return err
	}
	if err := m.AuditLegacy(ctx, queue); err != nil {
		return err
	}
	after := ""
	for {
		sources, err := m.readSummaries(ctx, queue, after, 100)
		if err != nil {
			return err
		}
		for _, source := range sources {
			identities, err := m.memberships(source)
			if err != nil {
				return err
			}
			for _, identity := range identities {
				var found int
				err := m.db.QueryRowContext(ctx, `SELECT 1 FROM change_uri_request_mapping_next WHERE queue = ? AND review_uri = ? AND change_uri = ? AND received_at_ms = ? AND request_id = ?`, queue, identity.ReviewURI(), identity.ChangeURI(), source.received, source.id).Scan(&found)
				if err != nil {
					return fmt.Errorf("missing staging membership queue=%q request=%q change=%q: %w", queue, source.id, identity.ChangeURI(), err)
				}
			}
			after = source.id
		}
		if len(sources) < 100 {
			break
		}
	}
	return m.verifyStagingRows(ctx, queue)
}

func (m *Migrator) verifyStagingRows(ctx context.Context, queue string) error {
	var last entity.RequestURI
	for {
		query := `SELECT review_uri, change_uri, received_at_ms, request_id FROM change_uri_request_mapping_next WHERE queue = ? ORDER BY review_uri, change_uri, received_at_ms, request_id LIMIT 100`
		args := []any{queue}
		if last.RequestID != "" {
			query = `SELECT review_uri, change_uri, received_at_ms, request_id FROM change_uri_request_mapping_next WHERE queue = ?
    AND (review_uri > ? OR (review_uri = ? AND change_uri > ?)
    OR (review_uri = ? AND change_uri = ? AND received_at_ms > ?)
    OR (review_uri = ? AND change_uri = ? AND received_at_ms = ? AND request_id > ?))
    ORDER BY review_uri, change_uri, received_at_ms, request_id LIMIT 100`
			args = []any{queue, last.ReviewURI, last.ReviewURI, last.ChangeURI, last.ReviewURI, last.ChangeURI, last.ReceivedAtMs, last.ReviewURI, last.ChangeURI, last.ReceivedAtMs, last.RequestID}
		}
		rows, err := m.db.QueryContext(ctx, query, args...)
		if err != nil {
			return err
		}
		batch := make([]entity.RequestURI, 0)
		for rows.Next() {
			var mapping entity.RequestURI
			if err := rows.Scan(&mapping.ReviewURI, &mapping.ChangeURI, &mapping.ReceivedAtMs, &mapping.RequestID); err != nil {
				rows.Close()
				return err
			}
			batch = append(batch, mapping)
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return err
		}
		for _, mapping := range batch {
			source, err := m.loadSummary(ctx, queue, mapping.RequestID)
			if err != nil {
				return err
			}
			identities, err := m.memberships(source)
			if err != nil {
				return err
			}
			matches := slices.ContainsFunc(identities, func(identity change.Identity) bool {
				return identity.ReviewURI() == mapping.ReviewURI && identity.ChangeURI() == mapping.ChangeURI
			})
			if source.received != mapping.ReceivedAtMs || !matches {
				return fmt.Errorf("unexpected staging membership queue=%q request=%q review=%q change=%q", queue, mapping.RequestID, mapping.ReviewURI, mapping.ChangeURI)
			}
			last = mapping
		}
		if len(batch) < 100 {
			return nil
		}
	}
}

// Queues inventories every source, legacy and staging queue, including orphan memberships.
func (m *Migrator) Queues(ctx context.Context) ([]string, error) {
	rows, err := m.db.QueryContext(ctx, `SELECT queue FROM (SELECT CAST(queue AS BINARY) AS queue FROM request_summary UNION SELECT CAST(queue AS BINARY) AS queue FROM change_uri_request_mapping UNION SELECT queue FROM change_uri_request_mapping_next) AS all_queues ORDER BY queue`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	queues := make([]string, 0)
	for rows.Next() {
		var queue string
		if err := rows.Scan(&queue); err != nil {
			return nil, err
		}
		if queue == "" {
			return nil, fmt.Errorf("empty legacy queue")
		}
		queues = append(queues, queue)
	}
	return queues, rows.Err()
}

func (m *Migrator) validateStagingSchema(ctx context.Context) error {
	var engine string
	if err := m.db.QueryRowContext(ctx, `SELECT ENGINE FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ?`, StagingTable).Scan(&engine); err != nil {
		return err
	}
	if engine != "InnoDB" {
		return fmt.Errorf("staging storage engine differs from canonical InnoDB")
	}
	rows, err := m.db.QueryContext(ctx, `SELECT COLUMN_NAME, COLUMN_TYPE, IS_NULLABLE FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ? ORDER BY ORDINAL_POSITION`, StagingTable)
	if err != nil {
		return err
	}
	columns := make([]string, 0)
	for rows.Next() {
		var name, kind, nullable string
		if err := rows.Scan(&name, &kind, &nullable); err != nil {
			rows.Close()
			return err
		}
		columns = append(columns, name+" "+kind+" "+nullable)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return err
	}
	if !slices.Equal(columns, []string{"queue varbinary(255) NO", "change_uri varbinary(255) NO", "received_at_ms bigint NO", "request_id varbinary(255) NO", "review_uri varbinary(255) NO"}) {
		return fmt.Errorf("staging schema differs from canonical column order/types: %v", columns)
	}
	var indexes string
	var indexParts int
	err = m.db.QueryRowContext(ctx, `SELECT COUNT(*), GROUP_CONCAT(CONCAT(INDEX_NAME, ':', NON_UNIQUE, ':', INDEX_TYPE, ':', COLUMN_NAME, ':', COALESCE(CAST(SUB_PART AS CHAR), 'full'), ':', COLLATION) ORDER BY INDEX_NAME, SEQ_IN_INDEX) FROM information_schema.STATISTICS WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ?`, StagingTable).Scan(&indexParts, &indexes)
	canonicalIndexes := "PRIMARY:0:BTREE:queue:full:A,PRIMARY:0:BTREE:review_uri:full:A,PRIMARY:0:BTREE:change_uri:full:A,PRIMARY:0:BTREE:received_at_ms:full:A,PRIMARY:0:BTREE:request_id:full:A"
	if errors.Is(err, sql.ErrNoRows) || err == nil && (indexParts != 5 || indexes != canonicalIndexes) {
		return fmt.Errorf("staging indexes differ from the canonical full-column ascending BTREE primary key")
	}
	return err
}
