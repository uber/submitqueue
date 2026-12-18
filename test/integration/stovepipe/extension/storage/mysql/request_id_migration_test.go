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
	"database/sql"
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"
	"github.com/uber-go/tally"
	mysqlcounter "github.com/uber/submitqueue/platform/extension/counter/mysql"
	"github.com/uber/submitqueue/stovepipe/entity"
	"github.com/uber/submitqueue/stovepipe/extension/storage"
	mysqlstorage "github.com/uber/submitqueue/stovepipe/extension/storage/mysql"
	"github.com/uber/submitqueue/test/testutil"
	"github.com/uber/submitqueue/tool/stovepiperequestids"
)

// The retired request-column declarations, independent of the tool's manifest.
var legacyRequestColumns = []struct {
	table, column, typ string
}{
	{"active_request", "request_id", "VARBINARY(255) NOT NULL"},
	{"broken_project", "first_broken_request_id", "VARBINARY(255) NOT NULL"},
	{"build", "request_id", "VARCHAR(255) NOT NULL"},
	{"fix_request", "request_id", "VARBINARY(255) NOT NULL"},
	{"fix_summary", "request_id", "VARBINARY(255) NOT NULL"},
	{"issue_log_by_acceptance", "request_id", "VARBINARY(255) NOT NULL"},
	{"issue_summary", "request_id", "VARBINARY(255) NOT NULL"},
	{"issue_tracking", "request_id", "VARBINARY(255) NOT NULL"},
	{"project_log", "first_broken_request_id", "VARBINARY(255) NOT NULL DEFAULT ''"},
	{"project_log_by_acceptance", "request_id", "VARBINARY(255) NOT NULL"},
	{"project_summary", "request_id", "VARBINARY(255) NOT NULL"},
	{"project_summary", "first_broken_request_id", "VARBINARY(255) NOT NULL"},
	{"project_tracking", "request_id", "VARBINARY(255) NOT NULL"},
	{"queue", "latest_request_id", "VARCHAR(255) NOT NULL DEFAULT ''"},
	{"queue", "last_green_request_id", "VARCHAR(255) NOT NULL DEFAULT ''"},
	{"request", "id", "VARCHAR(255) NOT NULL"},
	{"request_acceptance", "request_id", "VARBINARY(1020) NOT NULL"},
	{"request_issue_summary", "request_id", "VARBINARY(255) NOT NULL"},
	{"request_issues_by_project", "request_id", "VARBINARY(255) NOT NULL"},
	{"request_log", "request_id", "VARCHAR(255) NOT NULL"},
	{"request_projects_by_issue", "request_id", "VARBINARY(255) NOT NULL"},
	{"request_summary", "request_id", "VARCHAR(255) NOT NULL"},
	{"request_uri", "request_id", "VARCHAR(255) NOT NULL"},
	{"validation_fact", "request_id", "VARCHAR(255) NOT NULL"},
}

func testRequestIDMigration(t *testing.T, stack *testutil.ComposeStack, serverDB *sql.DB, schemaDir string) {
	t.Helper()
	for _, migratedQueueKeys := range []bool{false, true} {
		t.Run(fmt.Sprintf("QueueColumnsMigratedFirst=%t", migratedQueueKeys), func(t *testing.T) {
			ctx := t.Context()
			name := fmt.Sprintf("request_id_migration_%t", migratedQueueKeys)
			_, err := serverDB.ExecContext(ctx, "CREATE DATABASE "+name)
			require.NoError(t, err)
			t.Cleanup(func() { _, _ = serverDB.Exec("DROP DATABASE " + name) })
			dsn, err := stack.MySQLServiceDSN("mysql")
			require.NoError(t, err)
			config, err := mysql.ParseDSN(dsn)
			require.NoError(t, err)
			config.DBName = name
			connection, err := mysql.NewConnector(config)
			require.NoError(t, err)
			db := sql.OpenDB(connection)
			t.Cleanup(func() { _ = db.Close() })
			testutil.ApplySchema(t, testutil.NewTestLogger(t), db, schemaDir)
			testutil.ApplySchema(t, testutil.NewTestLogger(t), db, testutil.SchemaDir("platform/extension/counter/mysql/schema"))
			exec := func(query string, args ...any) {
				t.Helper()
				_, err := db.ExecContext(ctx, query, args...)
				require.NoError(t, err, "%s", query)
			}
			migrateQueueColumns := func() {
				for _, table := range []string{"request", "request_uri", "queue"} {
					key := "queue"
					if table == "queue" {
						key = "name"
					}
					exec("ALTER TABLE `" + table + "` MODIFY COLUMN `" + key + "` VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL")
				}
			}
			if migratedQueueKeys {
				migrateQueueColumns()
			}
			for _, item := range legacyRequestColumns {
				exec("ALTER TABLE `" + item.table + "` MODIFY COLUMN `" + item.column + "` " + item.typ)
			}
			exec(`INSERT INTO counter (queue,domain,value) VALUES ('other-main','request',37)`)
			exec(`INSERT INTO request (queue,id,uri,state,version) VALUES ('queue-main','9','commit/nine','succeeded',2),('queue-main','10','commit/ten','failed',3),('queue-main','9223372036854775807','commit/max','failed',1),('other-main','1','commit/one','succeeded',1),('other-main','9','other/nine','succeeded',1)`)
			exec("INSERT INTO `queue` (name,last_green_uri,latest_request_id,last_green_request_id,version) VALUES ('queue-main','commit/nine','10','9',5),('other-main','','','',1)")
			exec(`INSERT INTO request_uri (queue,uri,request_id,version) VALUES ('queue-main','commit/max','9223372036854775807',1)`)
			exec(`INSERT INTO request_acceptance (queue,accepted_at_ms,request_id) VALUES ('queue-main',100,'9'),('queue-main',100,'10'),('queue-main',99,'9223372036854775807'),('other-main',100,'1')`)
			exec(`INSERT INTO build (queue,id,request_id,status,version) VALUES ('queue-main','runner/1','10','failed',2)`)
			exec(`INSERT INTO active_request (queue,request_id) VALUES ('queue-main','9'),('queue-main','10')`)
			exec(`INSERT INTO fix_request (queue,executor_id,fix_id,request_id) VALUES ('queue-main','repair','fix/1','9'),('queue-main','repair','fix/1','10')`)
			exec(`INSERT INTO project_summary (queue,project,degree,request_id,changed_at_ms,first_broken_request_id,broken_since_ms,version) VALUES ('queue-main','green',0,'9',90,'',0,1)`)
			exec(`INSERT INTO project_log (queue,project,request_id,degree,timestamp_ms,state_source,first_broken_request_id,broken_since_ms) VALUES ('queue-main','green',9,0,90,'project_fact','',0),('queue-main','bad',10,1,100,'project_fact','9',90)`)
			exec(`INSERT INTO project_log (queue,project,request_id,degree,timestamp_ms,state_source,first_broken_request_id,broken_since_ms) VALUES ('other-main','retained-recovery',35,0,350,'repository_green','32',320)`)
			require.NoError(t, stovepiperequestids.Run(ctx, db, "audit"), "recovery history outlives its source request and opening")
			// Other histories and provenance can also outlive the operational request.
			exec(`INSERT INTO request_acceptance (queue,accepted_at_ms,request_id) VALUES ('other-main',349,'35')`)
			exec(`INSERT INTO issue_log_by_acceptance (queue,task_id,unit_id,accepted_at_ms,request_id) VALUES ('other-main','test','unit',350,'9'),('other-main','test','unit',350,'10'),('other-main','test','unit',349,'35')`)
			exec(`INSERT INTO project_log_by_acceptance (queue,project,accepted_at_ms,request_id) VALUES ('other-main','retained-recovery',350,'9'),('other-main','retained-recovery',350,'10'),('other-main','retained-recovery',349,'35')`)
			exec(`INSERT INTO build (queue,id,request_id,status,version) VALUES ('other-main','retained-build','31','succeeded',2)`)
			exec(`INSERT INTO project_summary (queue,project,degree,request_id,changed_at_ms,first_broken_request_id,broken_since_ms,version) VALUES ('other-main','retained-broken',1,'34',340,'32',320,1)`)
			exec(`INSERT INTO broken_project (queue,project,first_broken_request_id) VALUES ('other-main','retained-broken','32')`)
			var version, found int
			for _, bad := range []string{"", "0", "09", "+9", "-9", "9 ", "9\n", "9\x00", "°", "9223372036854775808"} {
				exec(`INSERT INTO request_acceptance (queue,accepted_at_ms,request_id) VALUES ('queue-main',150,?)`, bad)
				require.ErrorContains(t, stovepiperequestids.Run(ctx, db, "apply"), "request_acceptance.request_id")
				require.NoError(t, db.QueryRowContext(ctx, `SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=DATABASE() AND table_name LIKE 'sp_request_id_%'`).Scan(&found))
				require.Zero(t, found, "validation must precede shadow writes")
				exec(`DELETE FROM request_acceptance WHERE queue='queue-main' AND accepted_at_ms=150`)
			}
			for _, unowned := range []string{"36", "10"} { // absent everywhere, then present only in another queue
				exec(`INSERT INTO request_uri (queue,uri,request_id,version) VALUES ('other-main','unowned',?,1)`, unowned)
				require.ErrorContains(t, stovepiperequestids.Run(ctx, db, "apply"), "request_uri.request_id")
				require.NoError(t, db.QueryRowContext(ctx, `SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=DATABASE() AND table_name LIKE 'sp_request_id_%'`).Scan(&found))
				require.Zero(t, found, "ownership must be checked before staging")
				exec(`DELETE FROM request_uri WHERE queue='other-main' AND uri='unowned'`)
			}
			exec(`INSERT INTO active_request (queue,request_id) VALUES ('other-main','10')`)
			require.ErrorContains(t, stovepiperequestids.Run(ctx, db, "audit"), "active_request.request_id")
			exec(`DELETE FROM active_request WHERE queue='other-main' AND request_id='10'`)
			exec(`UPDATE project_log SET first_broken_request_id='032' WHERE queue='other-main' AND project='retained-recovery'`)
			require.ErrorContains(t, stovepiperequestids.Run(ctx, db, "audit"), "project_log.first_broken_request_id")
			exec(`UPDATE project_log SET first_broken_request_id='32' WHERE queue='other-main' AND project='retained-recovery'`)
			exec(`UPDATE issue_log_by_acceptance SET request_id='035' WHERE queue='other-main' AND request_id='35'`)
			require.ErrorContains(t, stovepiperequestids.Run(ctx, db, "audit"), "issue_log_by_acceptance.request_id")
			exec(`UPDATE issue_log_by_acceptance SET request_id='35' WHERE queue='other-main' AND request_id='035'`)
			exec(`UPDATE project_log_by_acceptance SET request_id='9223372036854775808' WHERE queue='other-main' AND request_id='35'`)
			require.ErrorContains(t, stovepiperequestids.Run(ctx, db, "audit"), "project_log_by_acceptance.request_id")
			exec(`UPDATE project_log_by_acceptance SET request_id='35' WHERE queue='other-main' AND request_id='9223372036854775808'`)
			exec(`INSERT INTO request (queue,id,uri,state,version) VALUES ('queue-main','09','duplicate-nine','succeeded',1)`)
			require.ErrorContains(t, stovepiperequestids.Run(ctx, db, "apply"), "request.id")
			exec(`DELETE FROM request WHERE queue='queue-main' AND id='09'`)
			exec("UPDATE `queue` SET last_green_request_id='9223372036854775808' WHERE name='queue-main'")
			require.ErrorContains(t, stovepiperequestids.Run(ctx, db, "audit"), "last_green_request_id")
			exec("UPDATE `queue` SET last_green_request_id='9' WHERE name='queue-main'")
			require.NoError(t, db.QueryRowContext(ctx, `SELECT version FROM request WHERE queue='queue-main' AND id='10'`).Scan(&version))
			require.Equal(t, 3, version)
			exec(`CREATE TABLE sp_request_id_stage_build LIKE build`)
			require.ErrorContains(t, stovepiperequestids.Run(ctx, db, "apply"), "already exists")
			require.NoError(t, stovepiperequestids.Run(ctx, db, "reset-staging"))
			require.NoError(t, stovepiperequestids.Run(ctx, db, "audit"))
			require.NoError(t, stovepiperequestids.Run(ctx, db, "apply"))
			require.Error(t, stovepiperequestids.Run(ctx, db, "apply"), "do not overwrite retained originals")

			for _, item := range legacyRequestColumns {
				var liveType, savedType string
				const query = `SELECT column_type FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name=? AND column_name=?`
				require.NoError(t, db.QueryRowContext(ctx, query, item.table, item.column).Scan(&liveType))
				require.NoError(t, db.QueryRowContext(ctx, query, "sp_request_id_old_"+item.table, item.column).Scan(&savedType))
				require.Equal(t, "bigint", liveType)
				require.True(t, strings.HasPrefix(strings.ToLower(item.typ), savedType))
			}
			var queueType, queueCollation string
			require.NoError(t, db.QueryRowContext(ctx, `SELECT column_type, collation_name FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='request' AND column_name='queue'`).Scan(&queueType, &queueCollation))
			wantQueueType := "varchar(255)"
			if migratedQueueKeys {
				wantQueueType = "varchar(64)"
				require.Equal(t, "ascii_bin", queueCollation)
			}
			require.Equal(t, wantQueueType, queueType)
			backend, err := mysqlstorage.NewStorage(db, tally.NoopScope)
			require.NoError(t, err)
			bound, err := backend.For("queue-main")
			require.NoError(t, err)
			row, err := bound.GetRequestStore().Get(ctx, math.MaxInt64)
			require.NoError(t, err)
			require.Equal(t, int64(math.MaxInt64), row.ID)
			mapped, err := bound.GetRequestURIStore().GetIDByURI(ctx, "commit/max")
			require.NoError(t, err)
			require.Equal(t, row.ID, mapped)
			bookmark, err := bound.GetQueueStore().Get(ctx, "queue-main")
			require.NoError(t, err)
			require.Equal(t, int64(10), bookmark.LatestRequestID)
			require.Equal(t, int64(9), bookmark.LastGreenRequestID)
			other, err := backend.For("other-main")
			require.NoError(t, err)
			unset, err := other.GetQueueStore().Get(ctx, "other-main")
			require.NoError(t, err)
			require.Zero(t, unset.LastGreenRequestID)
			require.Zero(t, unset.LatestRequestID)
			otherNine, err := other.GetRequestStore().Get(ctx, 9)
			require.NoError(t, err)
			require.Equal(t, "other/nine", otherNine.URI)
			for _, id := range []int64{31, 32, 34, 35} {
				_, err := other.GetRequestStore().Get(ctx, id)
				require.ErrorIs(t, err, storage.ErrNotFound)
			}
			recovery, err := other.GetProjectLogStore().Get(ctx, "retained-recovery", 35)
			require.NoError(t, err)
			require.Equal(t, int64(35), recovery.RequestID)
			require.Equal(t, int64(32), recovery.FirstBrokenRequestID)
			require.Equal(t, int64(350), recovery.TimestampMs)
			require.Equal(t, int64(320), recovery.BrokenSinceMs)
			require.Zero(t, recovery.Degree)
			require.Equal(t, "repository_green", string(recovery.StateSource))
			retainedBuild, err := other.GetBuildStore().Get(ctx, "retained-build")
			require.NoError(t, err)
			require.Equal(t, int64(31), retainedBuild.RequestID)
			retainedSummary, err := other.GetProjectSummaryStore().Get(ctx, "retained-broken")
			require.NoError(t, err)
			require.Equal(t, int64(34), retainedSummary.RequestID)
			require.Equal(t, int64(32), retainedSummary.FirstBrokenRequestID)
			historyBounds := storage.RequestAcceptanceRange{AcceptedBeforeMs: 351, Limit: 1}
			for _, want := range []storage.RequestAcceptanceCursor{
				{AcceptedAtMs: 350, RequestID: 10},
				{AcceptedAtMs: 350, RequestID: 9},
				{AcceptedAtMs: 349, RequestID: 35},
			} {
				issues, err := other.GetIssueLogByAcceptanceStore().ListByIssue(ctx, "test", "unit", historyBounds)
				require.NoError(t, err)
				require.Equal(t, []entity.IssueLogByAcceptance{{TaskID: "test", UnitID: "unit", AcceptedAtMs: want.AcceptedAtMs, RequestID: want.RequestID}}, issues)
				projects, err := other.GetProjectLogByAcceptanceStore().ListByProject(ctx, "retained-recovery", historyBounds)
				require.NoError(t, err)
				require.Equal(t, []entity.ProjectLogByAcceptance{{Project: "retained-recovery", AcceptedAtMs: want.AcceptedAtMs, RequestID: want.RequestID}}, projects)
				historyBounds.Before = want
			}
			build, err := bound.GetBuildStore().Get(ctx, "runner/1")
			require.NoError(t, err)
			require.Equal(t, "runner/1", build.ID)
			require.Equal(t, int64(10), build.RequestID)
			green, err := bound.GetProjectLogStore().Get(ctx, "green", 9)
			require.NoError(t, err)
			require.Zero(t, green.FirstBrokenRequestID)
			broken, err := bound.GetProjectLogStore().Get(ctx, "bad", 10)
			require.NoError(t, err)
			require.Equal(t, int64(9), broken.FirstBrokenRequestID)
			active, err := bound.GetActiveRequestStore().List(ctx, 0, 10)
			require.NoError(t, err)
			require.Equal(t, []int64{9, 10}, active)
			fixed, err := bound.GetFixReportStore().ListRequests(ctx, "repair", "fix/1", 9, 1)
			require.NoError(t, err)
			require.Equal(t, []int64{10}, fixed)
			summary, err := bound.GetProjectSummaryStore().Get(ctx, "green")
			require.NoError(t, err)
			require.Zero(t, summary.FirstBrokenRequestID)
			boundRange := storage.RequestAcceptanceRange{AcceptedBeforeMs: 101, Limit: 1}
			for _, want := range []int64{10, 9, math.MaxInt64} {
				page, err := bound.GetRequestAcceptanceStore().List(ctx, boundRange)
				require.NoError(t, err)
				require.Len(t, page, 1)
				require.Equal(t, want, page[0].RequestID)
				boundRange.Before = storage.RequestAcceptanceCursor{AcceptedAtMs: page[0].AcceptedAtMs, RequestID: want}
			}

			exec(`UPDATE request SET version=4 WHERE queue='queue-main' AND id=10`)
			require.ErrorContains(t, stovepiperequestids.Run(ctx, db, "rollback"), "rollback is unsafe")
			exec(`UPDATE request SET version=3 WHERE queue='queue-main' AND id=10`)
			require.NoError(t, stovepiperequestids.Run(ctx, db, "rollback"))
			var restoredSource int64
			var restoredOpening string
			require.NoError(t, db.QueryRowContext(ctx, `SELECT request_id,first_broken_request_id FROM project_log WHERE queue='other-main' AND project='retained-recovery'`).Scan(&restoredSource, &restoredOpening))
			require.Equal(t, int64(35), restoredSource)
			require.Equal(t, "32", restoredOpening)
			for _, table := range []string{"issue_log_by_acceptance", "project_log_by_acceptance"} {
				var restoredID string
				require.NoError(t, db.QueryRowContext(ctx, "SELECT request_id FROM "+table+" WHERE queue='other-main' ORDER BY accepted_at_ms DESC, request_id DESC LIMIT 1").Scan(&restoredID))
				require.Equal(t, "9", restoredID, "rollback restores the original binary index order")
			}
			var legacyBookmark string
			require.NoError(t, db.QueryRowContext(ctx, "SELECT last_green_request_id FROM `queue` WHERE name='other-main'").Scan(&legacyBookmark))
			require.Empty(t, legacyBookmark)
			require.NoError(t, stovepiperequestids.Run(ctx, db, "reset-staging"))
			require.NoError(t, stovepiperequestids.Run(ctx, db, "audit"))
			if !migratedQueueKeys {
				require.NoError(t, stovepiperequestids.Run(ctx, db, "apply"))
				migrateQueueColumns()
				require.ErrorContains(t, stovepiperequestids.Run(ctx, db, "rollback"), "non-request columns differ")
				got, err := bound.GetRequestStore().Get(ctx, math.MaxInt64)
				require.NoError(t, err)
				require.Equal(t, row, got)
			}
			sequence := mysqlcounter.NewCounter(db, tally.NoopScope, "other-main")
			next, err := sequence.Next(ctx, "request")
			require.NoError(t, err)
			require.Equal(t, int64(38), next)
		})
	}
}
