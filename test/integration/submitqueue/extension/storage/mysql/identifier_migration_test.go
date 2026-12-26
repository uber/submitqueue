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

package mysql

import (
	"context"
	"database/sql"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/uber/submitqueue/test/testutil"
)

func (s *MySQLStorageIntegrationSuite) TestIdentifierMigration() {
	for _, tc := range []struct{ scope, schema string }{
		{"gateway", "submitqueue/gateway/extension/storage/mysql/schema"},
		{"orchestrator", "submitqueue/orchestrator/extension/storage/mysql/schema"},
		{"counter", "platform/extension/counter/mysql/schema"},
		{"stovepipe", "stovepipe/extension/storage/mysql/schema"},
		{"tango", "submitqueue/extension/conflict/tango/mysql/schema"},
	} {
		s.Run(tc.scope, func() {
			t := s.T()
			legacy, legacyDSN := s.createIdentifierDatabase(t, "ident_legacy_"+tc.scope)
			fresh, freshDSN := s.createIdentifierDatabase(t, "ident_fresh_"+tc.scope)
			testutil.ApplySchema(t, s.log, fresh, testutil.SchemaDir(tc.schema))
			installLegacyIdentifierSchema(t, legacy, tc.schema)
			freshPlan := runIdentifierCLI(t, freshDSN, tc.scope, "verify", true)
			assert.Contains(t, freshPlan, "0 required a change")

			switch tc.scope {
			case "gateway":
				const insert = `INSERT INTO change_uri_request_mapping (queue, change_uri, received_at_ms, request_id) VALUES (?, 'git://exact/change', ?, ?)`
				mustExecIdentifierSQL(t, legacy, insert, "main", 20, "10")
				mustExecIdentifierSQL(t, legacy, insert, "main", 10, "tail-1_a")
				mustExecIdentifierSQL(t, legacy, insert, "main", 20, "2")
				mustExecIdentifierSQL(t, legacy, insert, "other", 30, "tail-1_a")
				mustExecIdentifierSQL(t, legacy, `CREATE TABLE identifier_backup LIKE change_uri_request_mapping`)
				mustExecIdentifierSQL(t, legacy, `INSERT INTO identifier_backup SELECT * FROM change_uri_request_mapping`)
				for _, test := range []struct{ queue, id string }{
					{"", "ok"}, {"Main", "ok"}, {strings.Repeat("q", 65), "ok"}, {"q", ""},
					{"q", "é"}, {"q", "with/slash"}, {"q", "suffix "}, {"q", strings.Repeat("r", 33)},
				} {
					mustExecIdentifierSQL(t, legacy, `INSERT INTO request_receipt (queue, received_at_ms, request_id) VALUES (?, 1, ?)`, test.queue, test.id)
					runIdentifierCLI(t, legacyDSN, tc.scope, "apply", false)
					assert.NotEqual(t, mysqlTableDefinition(t, legacy, "change_uri_request_mapping"), mysqlTableDefinition(t, fresh, "change_uri_request_mapping"))
					mustExecIdentifierSQL(t, legacy, `DELETE FROM request_receipt`)
				}
			case "stovepipe":
				mustExecIdentifierSQL(t, legacy, `INSERT INTO active_request (queue, request_id) VALUES ('main', '00007')`)
				for _, legacyAlias := range []string{"main ", "Main"} {
					mustExecIdentifierSQL(t, legacy, `INSERT INTO active_request (queue, request_id) VALUES (?, '00007')`, legacyAlias)
					assert.Contains(t, runIdentifierCLI(t, legacyDSN, tc.scope, "apply", false), "active_request.queue has values outside")
					var rows int
					require.NoError(t, legacy.QueryRow(`SELECT COUNT(*) FROM active_request`).Scan(&rows))
					assert.Equal(t, 2, rows)
					mustExecIdentifierSQL(t, legacy, `DELETE FROM active_request WHERE queue = CAST(? AS BINARY)`, legacyAlias)
				}
				mustExecIdentifierSQL(t, legacy, `INSERT INTO issue_log_by_acceptance
					(queue, task_id, unit_id, accepted_at_ms, request_id) VALUES ('main', 'task', 'unit', 30, '10'), ('main', 'task', 'unit', 20, '2'), ('other', 'task', 'unit', 40, '2')`)
				mustExecIdentifierSQL(t, legacy, `INSERT INTO project_log_by_acceptance
					(queue, project, accepted_at_ms, request_id) VALUES ('main', 'project', 30, '10'), ('main', 'project', 20, '2'), ('other', 'project', 40, '2')`)
				mustExecIdentifierSQL(t, legacy, `INSERT INTO project_log_by_acceptance
					(queue, project, accepted_at_ms, request_id) VALUES ('main ', 'project', 20, '2')`)
				assert.Contains(t, runIdentifierCLI(t, legacyDSN, tc.scope, "apply", false), "project_log_by_acceptance.queue has values outside")
				assert.NotEqual(t, mysqlTableDefinition(t, fresh, "active_request"), mysqlTableDefinition(t, legacy, "active_request"))
				mustExecIdentifierSQL(t, legacy, `DELETE FROM project_log_by_acceptance WHERE queue = CAST('main ' AS BINARY)`)
			case "orchestrator":
				mustExecIdentifierSQL(t, legacy, `INSERT INTO request_batch (queue, request_id, batch_id, version) VALUES ('queue_a', 'r-01', 'b_002', 1)`)
			}

			runIdentifierCLI(t, legacyDSN, tc.scope, "audit", true)
			runIdentifierCLI(t, legacyDSN, tc.scope, "verify", false)
			runIdentifierCLI(t, legacyDSN, tc.scope, "apply", true)
			assert.Contains(t, runIdentifierCLI(t, legacyDSN, tc.scope, "apply", true), "0 required a change")
			assert.Contains(t, runIdentifierCLI(t, legacyDSN, tc.scope, "verify", true), "0 required a change")

			files, err := filepath.Glob(filepath.Join(testutil.SchemaDir(tc.schema), "*.sql"))
			require.NoError(t, err)
			for _, file := range files {
				table := strings.TrimSuffix(filepath.Base(file), ".sql")
				assert.Equal(t, mysqlTableDefinition(t, fresh, table), mysqlTableDefinition(t, legacy, table), table)
			}
			switch tc.scope {
			case "gateway":
				rows, err := legacy.Query(`SELECT received_at_ms, request_id FROM change_uri_request_mapping WHERE queue = 'main' AND change_uri = 'git://exact/change' ORDER BY received_at_ms DESC, request_id DESC LIMIT 4`)
				require.NoError(t, err)
				defer rows.Close()
				var ids []string
				var times []int64
				for rows.Next() {
					var id string
					var received int64
					require.NoError(t, rows.Scan(&received, &id))
					ids = append(ids, id)
					times = append(times, received)
				}
				require.NoError(t, rows.Err())
				assert.Equal(t, []string{"2", "10", "tail-1_a"}, ids)
				assert.Equal(t, []int64{20, 20, 10}, times)
				_, err = legacy.Exec(`INSERT INTO change_uri_request_mapping (queue, change_uri, received_at_ms, request_id) VALUES ('main', 'git://exact/change', 10, 'tail-1_a')`)
				var duplicate *mysql.MySQLError
				require.ErrorAs(t, err, &duplicate)
				assert.Equal(t, uint16(1062), duplicate.Number)
				var explain string
				require.NoError(t, legacy.QueryRow(`EXPLAIN FORMAT=JSON SELECT queue, change_uri, received_at_ms, request_id FROM change_uri_request_mapping WHERE queue = 'main' AND change_uri = 'git://exact/change' ORDER BY received_at_ms DESC, request_id DESC LIMIT 4`).Scan(&explain))
				assert.Contains(t, explain, `"key": "PRIMARY"`)
				assert.NotContains(t, explain, `"using_filesort": true`)
				mustExecIdentifierSQL(t, legacy, `RENAME TABLE change_uri_request_mapping TO identifier_converted, identifier_backup TO change_uri_request_mapping`)
				runIdentifierCLI(t, legacyDSN, tc.scope, "verify", false)
				var restoredCount int
				require.NoError(t, legacy.QueryRow(`SELECT COUNT(*) FROM change_uri_request_mapping WHERE request_id = 'tail-1_a'`).Scan(&restoredCount))
				assert.Equal(t, 2, restoredCount)
				runIdentifierCLI(t, legacyDSN, tc.scope, "apply", true)
			case "stovepipe":
				var id string
				require.NoError(t, legacy.QueryRow(`SELECT request_id FROM active_request WHERE queue = 'main'`).Scan(&id))
				assert.Equal(t, "00007", id)
				assertStovepipeAcceptanceProjection(t, legacy, `SELECT accepted_at_ms, request_id FROM issue_log_by_acceptance
					WHERE queue = 'main' AND task_id = 'task' AND unit_id = 'unit' ORDER BY accepted_at_ms DESC, request_id DESC LIMIT 3`)
				assertStovepipeAcceptanceProjection(t, legacy, `SELECT accepted_at_ms, request_id FROM project_log_by_acceptance
					WHERE queue = 'main' AND project = 'project' ORDER BY accepted_at_ms DESC, request_id DESC LIMIT 3`)
			case "orchestrator":
				var batch string
				require.NoError(t, legacy.QueryRow(`SELECT batch_id FROM request_batch WHERE queue = 'queue_a' AND request_id = 'r-01'`).Scan(&batch))
				assert.Equal(t, "b_002", batch)
			}
		})
	}
}

func assertStovepipeAcceptanceProjection(t *testing.T, db *sql.DB, query string) {
	t.Helper()
	rows, err := db.Query(query)
	require.NoError(t, err)
	defer rows.Close()
	var timestamps []int64
	var ids []string
	for rows.Next() {
		var acceptedAt int64
		var requestID string
		require.NoError(t, rows.Scan(&acceptedAt, &requestID))
		timestamps = append(timestamps, acceptedAt)
		ids = append(ids, requestID)
	}
	require.NoError(t, rows.Err())
	assert.Equal(t, []int64{30, 20}, timestamps)
	assert.Equal(t, []string{"10", "2"}, ids)
}

func (s *MySQLStorageIntegrationSuite) createIdentifierDatabase(t *testing.T, name string) (*sql.DB, string) {
	t.Helper()
	mustExecIdentifierSQL(t, s.db, "CREATE DATABASE "+name)
	t.Cleanup(func() { mustExecIdentifierSQL(t, s.db, "DROP DATABASE "+name) })
	dsn, err := s.stack.MySQLServiceDSN("mysql")
	require.NoError(t, err)
	cfg, err := mysql.ParseDSN(dsn)
	require.NoError(t, err)
	cfg.DBName = name
	connector, err := mysql.NewConnector(cfg)
	require.NoError(t, err)
	db := sql.OpenDB(connector)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	return db, cfg.FormatDSN()
}

func installLegacyIdentifierSchema(t *testing.T, db *sql.DB, dir string) {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(testutil.SchemaDir(dir), "*.sql"))
	require.NoError(t, err)
	require.NotEmpty(t, files)
	asciiColumn := regexp.MustCompile(`VARCHAR\((32|64)\) CHARACTER SET ascii COLLATE ascii_bin`)
	for _, path := range files {
		content, err := os.ReadFile(path)
		require.NoError(t, err)
		ddl := asciiColumn.ReplaceAllString(string(content), "VARCHAR(255)")
		if strings.HasPrefix(dir, "stovepipe/") && stovepipeBinaryQueue(filepath.Base(path)) {
			ddl = regexp.MustCompile(`(?m)^(\s*queue\s+)VARCHAR\(255\)`).ReplaceAllString(ddl, "${1}VARBINARY(255)")
		}
		_, err = db.Exec(ddl)
		require.NoError(t, err, "install legacy %s", filepath.Base(path))
	}
}

func stovepipeBinaryQueue(file string) bool {
	switch file {
	case "active_request.sql", "broken_project.sql", "build_issue.sql", "fix_report.sql", "fix_request.sql", "fix_summary.sql", "fix_tracking_state.sql", "issue_log.sql", "issue_log_by_acceptance.sql", "issue_repair.sql", "issue_state.sql", "issue_summary.sql", "issue_tracking.sql", "open_issue.sql", "project_fact_by_degree.sql", "project_log.sql", "project_log_by_acceptance.sql", "project_summary.sql", "project_tracking.sql", "queue_log.sql", "queue_summary.sql", "request_issue_summary.sql", "request_issues_by_project.sql", "request_projects_by_issue.sql":
		return true
	default:
		return false
	}
}

func runIdentifierCLI(t *testing.T, dsn, scope, mode string, wantPass bool) string {
	t.Helper()
	cfg, err := mysql.ParseDSN(dsn)
	require.NoError(t, err)
	binary := os.Getenv("IDENTIFIER_MIGRATION_CLI")
	require.NotEmpty(t, binary)
	cmd := exec.CommandContext(context.Background(), testutil.Runfile(binary), "-scope", scope, "-database", cfg.DBName, "-mode", mode, "-maintenance-window")
	cmd.Env = append(os.Environ(), "IDENTIFIER_MIGRATION_MYSQL_DSN="+dsn)
	output, err := cmd.CombinedOutput()
	if wantPass {
		require.NoError(t, err, "%s", output)
	} else {
		require.Error(t, err, "%s", output)
	}
	return string(output)
}

func mustExecIdentifierSQL(t *testing.T, db *sql.DB, query string, args ...any) {
	t.Helper()
	_, err := db.Exec(query, args...)
	require.NoError(t, err)
}

func mysqlTableDefinition(t *testing.T, db *sql.DB, table string) string {
	t.Helper()
	var name, ddl string
	require.NoError(t, db.QueryRow("SHOW CREATE TABLE `"+table+"`").Scan(&name, &ddl))
	return ddl
}
