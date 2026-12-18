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
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"sync"
	"testing"
	"time"

	drivermysql "github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"
	"github.com/uber-go/tally"
	"github.com/uber/submitqueue/platform/base/change"
	"github.com/uber/submitqueue/platform/base/change/identity"
	"github.com/uber/submitqueue/submitqueue/entity"
	"github.com/uber/submitqueue/submitqueue/extension/storage"
	gwmysql "github.com/uber/submitqueue/submitqueue/gateway/extension/storage/mysql"
	"github.com/uber/submitqueue/submitqueue/gateway/extension/storage/mysql/urimigration"
	"github.com/uber/submitqueue/test/testutil"
)

const legacyURIMappingDDL = `CREATE TABLE change_uri_request_mapping (
 queue VARCHAR(255) NOT NULL,
 change_uri VARCHAR(255) NOT NULL,
 received_at_ms BIGINT NOT NULL,
 request_id VARCHAR(255) NOT NULL,
 PRIMARY KEY (queue, change_uri, received_at_ms, request_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`

func (s *MySQLStorageIntegrationSuite) uriMigrationDatabase(t *testing.T, legacy bool) *sql.DB {
	t.Helper()
	name := fmt.Sprintf("uri_migration_%d", time.Now().UnixNano())
	_, err := s.db.Exec("CREATE DATABASE " + name)
	require.NoError(t, err)
	dsn, err := s.stack.MySQLServiceDSN("mysql")
	require.NoError(t, err)
	cfg, err := drivermysql.ParseDSN(dsn)
	require.NoError(t, err)
	cfg.DBName = name
	db, err := sql.Open("mysql", cfg.FormatDSN())
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, db.Close())
		_, err := s.db.Exec("DROP DATABASE " + name)
		require.NoError(t, err)
	})
	testutil.ApplySchema(t, s.log, db, testutil.SchemaDir("submitqueue/gateway/extension/storage/mysql/schema"))
	if legacy {
		_, err = db.Exec("DROP TABLE change_uri_request_mapping")
		require.NoError(t, err)
		_, err = db.Exec(legacyURIMappingDDL)
		require.NoError(t, err)
	}
	return db
}

func assertURIColumns(t *testing.T, db *sql.DB) {
	t.Helper()
	rows, err := db.Query(`SELECT COLUMN_NAME FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'change_uri_request_mapping' ORDER BY ORDINAL_POSITION`)
	require.NoError(t, err)
	defer rows.Close()
	var columns []string
	for rows.Next() {
		var column string
		require.NoError(t, rows.Scan(&column))
		columns = append(columns, column)
	}
	require.NoError(t, rows.Err())
	require.Equal(t, []string{"queue", "change_uri", "received_at_ms", "request_id", "review_uri"}, columns)
}

func writeLegacyReceipt(t *testing.T, db *sql.DB, id string, received int64, uri string, status entity.RequestStatus) {
	t.Helper()
	require.NoError(t, gwmysql.NewRequestSummaryStore(db, tally.NoopScope, "q").Create(context.Background(), entity.RequestSummary{Queue: "q", RequestID: id, ReceivedAtMs: received, ChangeURIs: []string{uri}, Status: status, StatusTimestampMs: received, Version: 1}))
	if status != entity.RequestStatusAccepting {
		_, err := db.Exec(`INSERT INTO change_uri_request_mapping (queue, change_uri, received_at_ms, request_id) VALUES ('q', ?, ?, ?)`, uri, received, id)
		require.NoError(t, err)
	}
}

func backfillAll(t *testing.T, m *urimigration.Migrator) {
	t.Helper()
	after := ""
	for {
		progress, err := m.Batch(context.Background(), "q", after, 1, true)
		require.NoError(t, err)
		after = progress.AfterRequestID
		if progress.Done {
			break
		}
	}
}

func (s *MySQLStorageIntegrationSuite) TestStorage_URIMappingVerifyAllEmptyShardCLI() {
	for _, tc := range []struct {
		name, alter string
		missing     bool
	}{
		{name: "canonical"},
		{name: "missing", missing: true},
		{name: "memory btree", alter: "DROP PRIMARY KEY, ADD PRIMARY KEY USING BTREE (queue, review_uri, change_uri, received_at_ms, request_id), ENGINE=MEMORY"},
		{name: "wrong key sequence", alter: "DROP PRIMARY KEY, ADD PRIMARY KEY (queue, change_uri, review_uri, received_at_ms, request_id)"},
		{name: "extra index", alter: "ADD KEY extra_request (request_id)"},
	} {
		s.T().Run(tc.name, func(t *testing.T) {
			db := s.uriMigrationDatabase(t, true)
			if !tc.missing {
				migration, err := urimigration.New(db, identity.Builtins())
				require.NoError(t, err)
				require.NoError(t, migration.Prepare(context.Background()))
				if tc.alter != "" {
					_, err := db.Exec("ALTER TABLE change_uri_request_mapping_next " + tc.alter)
					require.NoError(t, err)
				}
			}
			var database string
			require.NoError(t, db.QueryRow("SELECT DATABASE()").Scan(&database))
			dsn, err := s.stack.MySQLServiceDSN("mysql")
			require.NoError(t, err)
			cfg, err := drivermysql.ParseDSN(dsn)
			require.NoError(t, err)
			cfg.DBName = database
			cmd := exec.CommandContext(context.Background(), testutil.Runfile("tool/request-uri-migration/request-uri-migration_/request-uri-migration"), "--mode=verify-all", "--writers-drained")
			cmd.Env = append(os.Environ(), "SQ_URI_MIGRATION_DSN="+cfg.FormatDSN())
			output, err := cmd.Output()
			if tc.missing || tc.alter != "" {
				require.Error(t, err)
				require.Empty(t, output, "verification failures must not emit a success certificate")
				return
			}
			require.NoError(t, err)
			var certificate struct {
				Queues []string `json:"verified_queues"`
				Result string   `json:"result"`
			}
			require.NoError(t, json.Unmarshal(output, &certificate))
			require.NotNil(t, certificate.Queues)
			require.Empty(t, certificate.Queues)
			require.NotEmpty(t, certificate.Result)
		})
	}
}

func (s *MySQLStorageIntegrationSuite) TestStorage_URIMappingStagingRejectsSchemaDrift() {
	for _, tc := range []struct{ name, alter string }{
		{"memory btree", "DROP PRIMARY KEY, ADD PRIMARY KEY USING BTREE (queue, review_uri, change_uri, received_at_ms, request_id), ENGINE=MEMORY"},
		{"memory hash", "DROP PRIMARY KEY, ADD PRIMARY KEY USING HASH (queue, review_uri, change_uri, received_at_ms, request_id), ENGINE=MEMORY"},
		{"extra unique", "ADD UNIQUE KEY one_review_per_queue (queue, review_uri)"},
		{"extra secondary", "ADD KEY extra_request (request_id)"},
	} {
		s.T().Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			db := s.uriMigrationDatabase(t, true)
			writeLegacyReceipt(t, db, "9", 200, "phab://review.example.com/D12/1", entity.RequestStatusAccepted)
			migration, err := urimigration.New(db, identity.Builtins())
			require.NoError(t, err)
			require.NoError(t, migration.Prepare(ctx))
			_, err = db.Exec("ALTER TABLE change_uri_request_mapping_next " + tc.alter)
			require.NoError(t, err)
			if tc.name == "memory btree" {
				var kind string
				require.NoError(t, db.QueryRow(`SELECT INDEX_TYPE FROM information_schema.STATISTICS WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'change_uri_request_mapping_next' AND SEQ_IN_INDEX = 1`).Scan(&kind))
				require.Equal(t, "BTREE", kind)
			}
			require.Error(t, migration.Prepare(ctx))
			_, err = migration.Batch(ctx, "q", "", 100, true)
			require.Error(t, err)
			require.Error(t, migration.Verify(ctx, "q"))
			var count int
			require.NoError(t, db.QueryRow("SELECT COUNT(*) FROM change_uri_request_mapping_next").Scan(&count))
			require.Zero(t, count)
			require.NoError(t, db.QueryRow("SELECT COUNT(*) FROM change_uri_request_mapping").Scan(&count))
			require.Equal(t, 1, count)
		})
	}
}

func (s *MySQLStorageIntegrationSuite) TestStorage_URIMappingFreshBoundedReads() {
	t := s.T()
	ctx := context.Background()
	db := s.uriMigrationDatabase(t, false)
	assertURIColumns(t, db)
	store := gwmysql.NewRequestURIStore(db, tally.NoopScope, "q")
	original := "phab://review.example.com/D12/1?hint=A%2fB"
	review := change.ReviewURI("phab://review.example.com/D12")
	for _, receipt := range []struct {
		id string
		at int64
	}{{"1", 100}, {"10", 200}, {"9", 200}} {
		require.NoError(t, store.Create(ctx, entity.RequestURI{Queue: "q", ReviewURI: review, ChangeURI: original, RequestID: receipt.id, ReceivedAtMs: receipt.at}))
	}
	// A newer receipt of the same review must not leak into either exact result page.
	sibling := "phab://review.example.com/D12/2"
	require.NoError(t, store.Create(ctx, entity.RequestURI{Queue: "q", ReviewURI: review, ChangeURI: sibling, RequestID: "11", ReceivedAtMs: 300}))
	first, err := store.ListByChangeURI(ctx, review, original, storage.RequestReceiptCursor{}, 1)
	require.NoError(t, err)
	require.Len(t, first, 1)
	require.Equal(t, "9", first[0].RequestID)
	second, err := store.ListByChangeURI(ctx, review, original, storage.RequestReceiptCursor{ReceivedAtMs: 200, RequestID: "9"}, 1)
	require.NoError(t, err)
	require.Len(t, second, 1)
	require.Equal(t, "10", second[0].RequestID)
	third, err := store.ListByChangeURI(ctx, review, original, storage.RequestReceiptCursor{ReceivedAtMs: 200, RequestID: "10"}, 1)
	require.NoError(t, err)
	require.Len(t, third, 1)
	require.Equal(t, "1", third[0].RequestID)
	var plan string
	require.NoError(t, db.QueryRow(`EXPLAIN FORMAT=JSON SELECT queue, review_uri, change_uri, received_at_ms, request_id FROM change_uri_request_mapping WHERE queue = ? AND review_uri = ? AND change_uri = ? ORDER BY received_at_ms DESC, request_id DESC LIMIT 1`, "q", review, original).Scan(&plan))
	require.Contains(t, plan, `"key": "PRIMARY"`)
	var exactPlan struct {
		QueryBlock struct {
			Ordering struct {
				Table struct {
					UsedKeyParts []string `json:"used_key_parts"`
				} `json:"table"`
			} `json:"ordering_operation"`
		} `json:"query_block"`
	}
	require.NoError(t, json.Unmarshal([]byte(plan), &exactPlan))
	require.Equal(t, []string{"queue", "review_uri", "change_uri"}, exactPlan.QueryBlock.Ordering.Table.UsedKeyParts)
	require.NotContains(t, plan, `"using_filesort": true`)
	t.Logf("bounded exact primary-key receipt read plan=%s", plan)
	require.NoError(t, db.QueryRow(`EXPLAIN FORMAT=JSON SELECT DISTINCT change_uri FROM change_uri_request_mapping WHERE queue = ? AND review_uri = ? ORDER BY change_uri LIMIT 3`, "q", review).Scan(&plan))
	require.Contains(t, plan, `"key": "PRIMARY"`)
	require.NotContains(t, plan, `"using_filesort": true`)
	t.Logf("review-prefix change enumeration plan=%s", plan)
	rows, err := db.Query(`SELECT DISTINCT change_uri FROM change_uri_request_mapping WHERE queue = ? AND review_uri = ? ORDER BY change_uri LIMIT 3`, "q", review)
	require.NoError(t, err)
	defer rows.Close()
	var originals []string
	for rows.Next() {
		var original string
		require.NoError(t, rows.Scan(&original))
		originals = append(originals, original)
	}
	require.NoError(t, rows.Err())
	require.Equal(t, []string{original, sibling}, originals)
	caseVariant := "phab://review.example.com/D12/1?hint=a%2FB"
	got, err := store.ListByChangeURI(ctx, review, caseVariant, storage.RequestReceiptCursor{}, 10)
	require.NoError(t, err)
	require.Empty(t, got)
	require.NoError(t, store.Create(ctx, entity.RequestURI{Queue: "q", ReviewURI: review, ChangeURI: caseVariant, RequestID: "9", ReceivedAtMs: 200}))
	got, err = store.ListByChangeURI(ctx, "phab://REVIEW.example.com/D12", original, storage.RequestReceiptCursor{}, 10)
	require.NoError(t, err)
	require.Empty(t, got)
	other := gwmysql.NewRequestURIStore(db, tally.NoopScope, "Q")
	got, err = other.ListByChangeURI(ctx, review, original, storage.RequestReceiptCursor{}, 10)
	require.NoError(t, err)
	require.Empty(t, got)
	mapping := entity.RequestURI{Queue: "Q", ReviewURI: review, ChangeURI: original, RequestID: "9", ReceivedAtMs: 200}
	require.NoError(t, other.Create(ctx, mapping))
	mapping.Queue = "q"
	require.Error(t, other.Create(ctx, mapping))
	for _, limit := range []int{0, -1, 102} {
		_, err := store.ListByChangeURI(ctx, review, original, storage.RequestReceiptCursor{}, limit)
		require.Error(t, err)
	}
	_, err = store.ListByChangeURI(ctx, review, original, storage.RequestReceiptCursor{RequestID: "9"}, 1)
	require.Error(t, err)
}

func (s *MySQLStorageIntegrationSuite) TestStorage_URIMappingLegacyMigration() {
	t := s.T()
	ctx := context.Background()
	db := s.uriMigrationDatabase(t, true)
	original := "phab://review.example.com/D12/1?hint=A%2fB"
	newer := "phab://review.example.com/D12/2"
	writeLegacyReceipt(t, db, "9", 200, original, entity.RequestStatusAccepted)
	writeLegacyReceipt(t, db, "10", 200, newer, entity.RequestStatusAccepted)
	writeLegacyReceipt(t, db, "1", 100, original, entity.RequestStatusAccepting)
	migration, err := urimigration.New(db, identity.Builtins())
	require.NoError(t, err)
	require.NoError(t, migration.AuditLegacy(ctx, "q"))
	audit, err := migration.Batch(ctx, "q", "", 100, false)
	require.NoError(t, err)
	require.Equal(t, 3, audit.Scanned)
	require.Equal(t, 2, audit.Memberships)
	var oldCount, shadowCount int
	require.NoError(t, db.QueryRow("SELECT COUNT(*) FROM change_uri_request_mapping").Scan(&oldCount))
	require.Equal(t, 2, oldCount)
	require.Error(t, db.QueryRow("SELECT COUNT(*) FROM change_uri_request_mapping_next").Scan(&shadowCount), "audit must not create staging or mutate old reads/writes")
	writeLegacyReceipt(t, db, "8", 150, newer, entity.RequestStatusAccepted)
	require.NoError(t, migration.AuditLegacy(ctx, "q"))
	require.NoError(t, migration.Prepare(ctx))
	require.NoError(t, migration.Prepare(ctx))
	_, err = db.Exec(`ALTER TABLE change_uri_request_mapping_next DROP PRIMARY KEY, ADD PRIMARY KEY (queue, review_uri(20), change_uri, received_at_ms, request_id)`)
	require.NoError(t, err)
	require.Error(t, migration.Prepare(ctx))
	_, err = db.Exec(`ALTER TABLE change_uri_request_mapping_next DROP PRIMARY KEY, ADD PRIMARY KEY (queue, review_uri, change_uri, received_at_ms DESC, request_id)`)
	require.NoError(t, err)
	require.Error(t, migration.Prepare(ctx))
	_, err = db.Exec(`ALTER TABLE change_uri_request_mapping_next DROP PRIMARY KEY, ADD PRIMARY KEY (queue, review_uri, change_uri, received_at_ms, request_id)`)
	require.NoError(t, err)
	require.NoError(t, migration.Prepare(ctx))
	progress, err := migration.Batch(ctx, "q", "", 1, true)
	require.NoError(t, err)
	require.Equal(t, "1", progress.AfterRequestID)
	require.False(t, progress.Done)
	progress, err = migration.Batch(ctx, "q", progress.AfterRequestID, 1, true)
	require.NoError(t, err)
	require.Equal(t, "10", progress.AfterRequestID)
	var writers sync.WaitGroup
	failures := make(chan error, 2)
	for range 2 {
		writers.Add(1)
		go func() { defer writers.Done(); _, err := migration.Batch(ctx, "q", "", 100, true); failures <- err }()
	}
	writers.Wait()
	close(failures)
	for err := range failures {
		require.NoError(t, err)
	}
	backfillAll(t, migration)
	require.NoError(t, migration.Verify(ctx, "q"))
	// A resumed old writer can change an already-scanned accepting receipt; final verification catches the missing memberships.
	failures = make(chan error, 2)
	writers.Add(2)
	go func() { defer writers.Done(); _, err := migration.Batch(ctx, "q", "1", 100, true); failures <- err }()
	go func() {
		defer writers.Done()
		_, err := db.Exec(`UPDATE request_summary SET status = 'accepted' WHERE queue = 'q' AND request_id = '1'`)
		if err == nil {
			_, err = db.Exec(`INSERT INTO change_uri_request_mapping VALUES ('q', ?, 100, '1')`, original)
		}
		failures <- err
	}()
	writers.Wait()
	close(failures)
	for err := range failures {
		require.NoError(t, err)
	}
	require.Error(t, migration.Verify(ctx, "q"))
	backfillAll(t, migration)
	require.NoError(t, migration.Verify(ctx, "q"))
	unknown := "custom://review.example.com/reviews/1/version/1"
	_, err = db.Exec(`INSERT INTO change_uri_request_mapping VALUES ('q', ?, 300, '9')`, unknown)
	require.NoError(t, err)
	require.Error(t, migration.AuditLegacy(ctx, "q"))
	_, err = db.Exec(`DELETE FROM change_uri_request_mapping WHERE change_uri = ?`, unknown)
	require.NoError(t, err)
	_, err = db.Exec(`INSERT INTO change_uri_request_mapping_next VALUES ('q', ?, 200, '9', 'phab://review.example.com/D999')`, original)
	require.NoError(t, err)
	require.Error(t, migration.Verify(ctx, "q"))
	_, err = db.Exec(`DELETE FROM change_uri_request_mapping_next WHERE review_uri = 'phab://review.example.com/D999'`)
	require.NoError(t, err)
	_, err = db.Exec(`UPDATE request_summary SET change_uris = JSON_ARRAY('malformed') WHERE queue = 'q' AND request_id = '8'`)
	require.NoError(t, err)
	_, err = migration.Batch(ctx, "q", "", 100, true)
	require.Error(t, err)
	raw, _ := json.Marshal([]string{newer})
	_, err = db.Exec(`UPDATE request_summary SET change_uris = ? WHERE queue = 'q' AND request_id = '8'`, raw)
	require.NoError(t, err)
	backfillAll(t, migration)
	queues, err := migration.Queues(ctx)
	require.NoError(t, err)
	require.Equal(t, []string{"q"}, queues)
	require.NoError(t, migration.Verify(ctx, "q"))
	_, err = db.Exec(`RENAME TABLE change_uri_request_mapping TO change_uri_request_mapping_legacy, change_uri_request_mapping_next TO change_uri_request_mapping`)
	require.NoError(t, err)
	assertURIColumns(t, db)
	store := gwmysql.NewRequestURIStore(db, tally.NoopScope, "q")
	review := change.ReviewURI("phab://review.example.com/D12")
	exact, err := store.ListByChangeURI(ctx, review, original, storage.RequestReceiptCursor{}, 100)
	require.NoError(t, err)
	require.Len(t, exact, 2)
	require.Equal(t, []string{"9", "1"}, []string{exact[0].RequestID, exact[1].RequestID})
	require.Equal(t, original, exact[0].ChangeURI)
	require.Equal(t, review, exact[0].ReviewURI)
	exact, err = store.ListByChangeURI(ctx, review, newer, storage.RequestReceiptCursor{}, 100)
	require.NoError(t, err)
	require.Len(t, exact, 2)
	require.Equal(t, []string{"10", "8"}, []string{exact[0].RequestID, exact[1].RequestID})
	// Before any new writes, reversing the swap recovers the untouched exact-only schema.
	_, err = db.Exec(`RENAME TABLE change_uri_request_mapping TO change_uri_request_mapping_next, change_uri_request_mapping_legacy TO change_uri_request_mapping`)
	require.NoError(t, err)
	require.NoError(t, db.QueryRow(`SELECT COUNT(*) FROM change_uri_request_mapping WHERE change_uri = ?`, original).Scan(&oldCount))
	require.Equal(t, 2, oldCount)
	require.NoError(t, migration.Verify(ctx, "q"))
}

func (s *MySQLStorageIntegrationSuite) TestStorage_URIMappingStackAndMultipleVerifyPages() {
	t := s.T()
	ctx := context.Background()
	db := s.uriMigrationDatabase(t, true)
	const first = "phab://review.example.com/D1/1"
	const second = "phab://review.example.com/D1/2"
	const review = "phab://review.example.com/D1"
	for i := 1; i <= 100; i++ {
		writeLegacyReceipt(t, db, fmt.Sprint(i), 100, first, entity.RequestStatusAccepted)
	}
	// The first 100 staged rows share a timestamp and change. The next page starts
	// with the other version of the same review, from the same request.
	_, err := db.Exec(`UPDATE request_summary SET change_uris = JSON_ARRAY(?, ?) WHERE queue = 'q' AND request_id = '1'`, first, second)
	require.NoError(t, err)
	_, err = db.Exec(`INSERT INTO change_uri_request_mapping VALUES ('q', ?, 100, '1')`, second)
	require.NoError(t, err)
	migration, err := urimigration.New(db, identity.Builtins())
	require.NoError(t, err)
	require.NoError(t, migration.Prepare(ctx))
	progress, err := migration.Batch(ctx, "q", "", 101, true)
	require.NoError(t, err)
	require.True(t, progress.Done)
	require.Equal(t, 101, progress.Memberships)
	var count int
	require.NoError(t, db.QueryRow(`SELECT COUNT(*) FROM change_uri_request_mapping_next WHERE queue = 'q' AND review_uri = ? AND request_id = '1'`, review).Scan(&count))
	require.Equal(t, 2, count)
	require.NoError(t, migration.Verify(ctx, "q"))
	_, err = db.Exec(`INSERT INTO change_uri_request_mapping_next VALUES ('q', ?, 100, '1', ?)`, second, "phab://review.example.com/D2")
	require.NoError(t, err)
	require.ErrorContains(t, migration.Verify(ctx, "q"), "unexpected staging membership")
}
