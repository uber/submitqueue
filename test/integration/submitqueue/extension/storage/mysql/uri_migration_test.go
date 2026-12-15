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
	"strings"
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
	require.Equal(t, []string{"queue", "received_at_ms", "request_id", "lookup_key"}, columns)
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

func (s *MySQLStorageIntegrationSuite) TestStorage_URIKeyVerifyAllEmptyShardCLI() {
	for _, tc := range []struct {
		name, alter string
		missing     bool
	}{
		{name: "canonical"},
		{name: "missing", missing: true},
		{name: "memory btree", alter: "DROP PRIMARY KEY, ADD PRIMARY KEY USING BTREE (queue, lookup_key, received_at_ms, request_id), ENGINE=MEMORY"},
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

func (s *MySQLStorageIntegrationSuite) TestStorage_URIKeyStagingRejectsSchemaDrift() {
	for _, tc := range []struct{ name, alter string }{
		{"memory btree", "DROP PRIMARY KEY, ADD PRIMARY KEY USING BTREE (queue, lookup_key, received_at_ms, request_id), ENGINE=MEMORY"},
		{"memory hash", "DROP PRIMARY KEY, ADD PRIMARY KEY USING HASH (queue, lookup_key, received_at_ms, request_id), ENGINE=MEMORY"},
		{"extra unique", "ADD UNIQUE KEY one_key_per_queue (queue, lookup_key)"},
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

func (s *MySQLStorageIntegrationSuite) TestStorage_URIKeyFreshBoundedReads() {
	t := s.T()
	ctx := context.Background()
	db := s.uriMigrationDatabase(t, false)
	assertURIColumns(t, db)
	store := gwmysql.NewRequestURIStore(db, tally.NoopScope, "q")
	original := "phab://review.example.com/D12/1?hint=A%2fB"
	review := change.ReviewURI("phab://review.example.com/D12")
	exactKey, reviewKey := entity.ChangeURIKey(original), entity.ReviewURIKey(review)
	for _, key := range []entity.RequestURIKey{exactKey, reviewKey} {
		for _, receipt := range []struct {
			id string
			at int64
		}{{"1", 100}, {"10", 200}, {"9", 200}} {
			require.NoError(t, store.Create(ctx, entity.RequestURI{Queue: "q", LookupKey: key, RequestID: receipt.id, ReceivedAtMs: receipt.at}))
		}
		first, err := store.ListByKey(ctx, key, storage.RequestReceiptCursor{}, 1)
		require.NoError(t, err)
		require.Equal(t, "9", first[0].RequestID)
		second, err := store.ListByKey(ctx, key, storage.RequestReceiptCursor{ReceivedAtMs: 200, RequestID: "9"}, 1)
		require.NoError(t, err)
		require.Equal(t, "10", second[0].RequestID)
		third, err := store.ListByKey(ctx, key, storage.RequestReceiptCursor{ReceivedAtMs: 200, RequestID: "10"}, 1)
		require.NoError(t, err)
		require.Equal(t, "1", third[0].RequestID)
		var plan []byte
		require.NoError(t, db.QueryRow(`EXPLAIN FORMAT=JSON SELECT queue, lookup_key, received_at_ms, request_id FROM change_uri_request_mapping WHERE queue = ? AND lookup_key = ? ORDER BY received_at_ms DESC, request_id DESC LIMIT 1`, "q", key).Scan(&plan))
		var parsed map[string]any
		require.NoError(t, json.Unmarshal(plan, &parsed))
		require.Contains(t, string(plan), `"key": "PRIMARY"`)
		require.NotContains(t, string(plan), `"using_filesort": true`)
		t.Logf("bounded primary-key receipt read key=%s plan=%s", key, plan)
	}
	caseVariant := entity.ChangeURIKey("phab://review.example.com/D12/1?hint=a%2FB")
	got, err := store.ListByKey(ctx, caseVariant, storage.RequestReceiptCursor{}, 10)
	require.NoError(t, err)
	require.Empty(t, got)
	require.NoError(t, store.Create(ctx, entity.RequestURI{Queue: "q", LookupKey: caseVariant, RequestID: "9", ReceivedAtMs: 200}))
	other := gwmysql.NewRequestURIStore(db, tally.NoopScope, "Q")
	got, err = other.ListByKey(ctx, reviewKey, storage.RequestReceiptCursor{}, 10)
	require.NoError(t, err)
	require.Empty(t, got)
	require.NoError(t, other.Create(ctx, entity.RequestURI{Queue: "Q", LookupKey: reviewKey, RequestID: "9", ReceivedAtMs: 200}))
	require.Error(t, other.Create(ctx, entity.RequestURI{Queue: "q", LookupKey: reviewKey, RequestID: "9", ReceivedAtMs: 200}))
	for _, limit := range []int{0, -1, 102} {
		_, err := store.ListByKey(ctx, reviewKey, storage.RequestReceiptCursor{}, limit)
		require.Error(t, err)
	}
	_, err = store.ListByKey(ctx, reviewKey, storage.RequestReceiptCursor{RequestID: "9"}, 1)
	require.Error(t, err)
}

func (s *MySQLStorageIntegrationSuite) TestStorage_URIKeyLegacyMigration() {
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
	require.Equal(t, 4, audit.Memberships)
	var oldCount, shadowCount int
	require.NoError(t, db.QueryRow("SELECT COUNT(*) FROM change_uri_request_mapping").Scan(&oldCount))
	require.Equal(t, 2, oldCount)
	require.Error(t, db.QueryRow("SELECT COUNT(*) FROM change_uri_request_mapping_next").Scan(&shadowCount), "audit must not create staging or mutate old reads/writes")
	writeLegacyReceipt(t, db, "8", 150, newer, entity.RequestStatusAccepted)
	require.NoError(t, migration.AuditLegacy(ctx, "q"))
	require.NoError(t, migration.Prepare(ctx))
	require.NoError(t, migration.Prepare(ctx))
	_, err = db.Exec(`ALTER TABLE change_uri_request_mapping_next DROP PRIMARY KEY, ADD PRIMARY KEY (queue, lookup_key(20), received_at_ms, request_id)`)
	require.NoError(t, err)
	require.Error(t, migration.Prepare(ctx))
	_, err = db.Exec(`ALTER TABLE change_uri_request_mapping_next DROP PRIMARY KEY, ADD PRIMARY KEY (queue, lookup_key, received_at_ms DESC, request_id)`)
	require.NoError(t, err)
	require.Error(t, migration.Prepare(ctx))
	_, err = db.Exec(`ALTER TABLE change_uri_request_mapping_next DROP PRIMARY KEY, ADD PRIMARY KEY (queue, lookup_key, received_at_ms, request_id)`)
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
	_, err = db.Exec(`INSERT INTO change_uri_request_mapping_next VALUES ('q', 300, '9', 'r:phab://review.example.com/D999')`)
	require.NoError(t, err)
	require.Error(t, migration.Verify(ctx, "q"))
	_, err = db.Exec(`DELETE FROM change_uri_request_mapping_next WHERE lookup_key = 'r:phab://review.example.com/D999'`)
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
	review := entity.ReviewURIKey(change.ReviewURI("phab://review.example.com/D12"))
	memberships, err := store.ListByKey(ctx, review, storage.RequestReceiptCursor{}, 100)
	require.NoError(t, err)
	ids := make([]string, 0)
	for _, row := range memberships {
		ids = append(ids, row.RequestID)
	}
	require.Equal(t, []string{"9", "10", "8", "1"}, ids)
	exact, err := store.ListByKey(ctx, entity.ChangeURIKey(original), storage.RequestReceiptCursor{}, 100)
	require.NoError(t, err)
	require.Len(t, exact, 2)
	require.Equal(t, entity.ChangeURIKey(original), exact[0].LookupKey)
	// Before any new writes, reversing the swap recovers the untouched exact-only schema.
	_, err = db.Exec(`RENAME TABLE change_uri_request_mapping TO change_uri_request_mapping_next, change_uri_request_mapping_legacy TO change_uri_request_mapping`)
	require.NoError(t, err)
	require.NoError(t, db.QueryRow(`SELECT COUNT(*) FROM change_uri_request_mapping WHERE change_uri = ?`, original).Scan(&oldCount))
	require.Equal(t, 2, oldCount)
	require.NoError(t, migration.Verify(ctx, "q"))
}

func (s *MySQLStorageIntegrationSuite) TestStorage_URIReviewStackMembershipDeduplication() {
	parsed, err := change.ParseIdentities(change.Change{URIs: []string{"phab://review.example.com/D1/1", "phab://review.example.com/D1/2"}}, identity.Builtins())
	require.NoError(s.T(), err)
	keys := entity.RequestURIKeys(parsed)
	require.Len(s.T(), keys, 3)
	require.Equal(s.T(), 1, strings.Count(fmt.Sprint(keys), "r:phab://review.example.com/D1"))
}
