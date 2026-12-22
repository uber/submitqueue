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

// Package stovepiperequestids implements the offline MySQL request-ID cutover.
package stovepiperequestids

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
)

const (
	stagePrefix = "sp_request_id_stage_"
	oldPrefix   = "sp_request_id_old_"
)

type requestColumn struct {
	name         string
	allowAbsence bool
	defaultZero  bool
	requireOwner bool
}

type requestTable struct {
	name  string
	queue string
	ids   []requestColumn
}

func requestOrdinalTable(table string) requestTable {
	return requestTable{name: table, queue: "queue", ids: []requestColumn{{name: "request_id"}}}
}

// Only ownership indexes require an owning request; history, projections, and
// source-order boundaries retain their ordinals independently.
var requestTables = []requestTable{
	{name: "request", queue: "queue", ids: []requestColumn{{name: "id"}}},
	{name: "queue", queue: "name", ids: []requestColumn{
		{name: "latest_request_id", allowAbsence: true, defaultZero: true},
		{name: "last_green_request_id", allowAbsence: true, defaultZero: true},
	}},
	{name: "active_request", queue: "queue", ids: []requestColumn{{name: "request_id", requireOwner: true}}},
	requestOrdinalTable("build"),
	requestOrdinalTable("fix_request"),
	requestOrdinalTable("fix_summary"),
	requestOrdinalTable("issue_log_by_acceptance"),
	requestOrdinalTable("issue_summary"),
	requestOrdinalTable("issue_tracking"),
	{name: "broken_project", queue: "queue", ids: []requestColumn{{name: "first_broken_request_id"}}},
	{name: "project_log", queue: "queue", ids: []requestColumn{
		{name: "request_id"},
		{name: "first_broken_request_id", allowAbsence: true, defaultZero: true},
	}},
	requestOrdinalTable("project_log_by_acceptance"),
	{name: "project_summary", queue: "queue", ids: []requestColumn{
		{name: "request_id"},
		{name: "first_broken_request_id", allowAbsence: true},
	}},
	requestOrdinalTable("project_tracking"),
	requestOrdinalTable("request_acceptance"),
	requestOrdinalTable("request_issue_summary"),
	requestOrdinalTable("request_issues_by_project"),
	requestOrdinalTable("request_log"),
	requestOrdinalTable("request_projects_by_issue"),
	requestOrdinalTable("request_summary"),
	{name: "request_uri", queue: "queue", ids: []requestColumn{{name: "request_id", requireOwner: true}}},
	requestOrdinalTable("validation_fact"),
}

// Run audits the current schema, applies the atomic offline swap, rolls it back
// before writes resume, or resets abandoned staging tables. Except for audit,
// the caller must have stopped all services, scripts, producers and consumers
// using the database. The tool does not control their lifecycles.
func Run(ctx context.Context, db *sql.DB, action string) error {
	cn, err := db.Conn(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = cn.Close() }()
	// Named locks are connection-scoped; do not return one to the client pool.
	var locked int
	if err := cn.QueryRowContext(ctx, `SELECT GET_LOCK(CONCAT('sp_req_ids:', LEFT(SHA2(DATABASE(), 256), 48)), 0)`).Scan(&locked); err != nil {
		return fmt.Errorf("acquire migration lock: %w", err)
	}
	if locked != 1 {
		return fmt.Errorf("another request-ID migration holds this database's lock")
	}
	defer func() {
		_, _ = cn.ExecContext(context.WithoutCancel(ctx), `DO RELEASE_LOCK(CONCAT('sp_req_ids:', LEFT(SHA2(DATABASE(), 256), 48)))`)
	}()

	switch action {
	case "audit":
		return auditRequestIDs(ctx, cn, "", false)
	case "apply":
		return applyRequestIDs(ctx, cn)
	case "rollback":
		return rollbackRequestIDs(ctx, cn)
	case "reset-staging":
		if err := requireOldLayout(ctx, cn); err != nil {
			return err
		}
		for _, table := range requestTables {
			if _, err := cn.ExecContext(ctx, "DROP TABLE IF EXISTS "+quoteIdentifier(stagePrefix+table.name)); err != nil {
				return fmt.Errorf("reset staging table %s: %w", table.name, err)
			}
		}
		return nil
	default:
		return fmt.Errorf("unrecognized migration action %q", action)
	}
}

func applyRequestIDs(ctx context.Context, cn *sql.Conn) error {
	if err := requireOldLayout(ctx, cn); err != nil {
		return err
	}
	if err := requireNoTables(ctx, cn, stagePrefix); err != nil {
		return err
	}
	if err := auditRequestIDs(ctx, cn, "", false); err != nil {
		return err
	}
	if err := rejectUnsupportedDependencies(ctx, cn); err != nil {
		return err
	}
	if _, err := cn.ExecContext(ctx, `SET SESSION sql_mode = IF(FIND_IN_SET('STRICT_ALL_TABLES', @@SESSION.sql_mode), @@SESSION.sql_mode, CONCAT_WS(',', NULLIF(@@SESSION.sql_mode, ''), 'STRICT_ALL_TABLES'))`); err != nil {
		return fmt.Errorf("enable strict SQL mode: %w", err)
	}
	for _, table := range requestTables {
		if err := copyRequestTable(ctx, cn, table); err != nil {
			return fmt.Errorf("stage %s: %w", table.name, err)
		}
		if err := verifyRequestCopy(ctx, cn, table, "", stagePrefix); err != nil {
			return fmt.Errorf("verify stage: %w", err)
		}
	}
	if err := auditRequestIDs(ctx, cn, stagePrefix, true); err != nil {
		return err
	}
	var renames []string
	for _, table := range requestTables {
		name := quoteIdentifier(table.name)
		renames = append(renames, name+" TO "+quoteIdentifier(oldPrefix+table.name), quoteIdentifier(stagePrefix+table.name)+" TO "+name)
	}
	if _, err := cn.ExecContext(ctx, "RENAME TABLE "+strings.Join(renames, ", ")); err != nil {
		return fmt.Errorf("swap staged request-ID tables: %w", err)
	}
	return nil
}

func rollbackRequestIDs(ctx context.Context, cn *sql.Conn) error {
	if err := requireNoTables(ctx, cn, stagePrefix); err != nil {
		return err
	}
	if err := auditRequestIDs(ctx, cn, oldPrefix, false); err != nil {
		return fmt.Errorf("audit retained originals: %w", err)
	}
	if err := auditRequestIDs(ctx, cn, "", true); err != nil {
		return fmt.Errorf("audit numeric tables: %w", err)
	}
	if err := rejectUnsupportedDependencies(ctx, cn); err != nil {
		return err
	}
	for _, table := range requestTables {
		if err := verifyRequestCopy(ctx, cn, table, oldPrefix, ""); err != nil {
			return fmt.Errorf("live table differs from its retained original; offline rollback is unsafe: %w", err)
		}
	}
	var renames []string
	for _, table := range requestTables {
		name := quoteIdentifier(table.name)
		renames = append(renames, name+" TO "+quoteIdentifier(stagePrefix+table.name), quoteIdentifier(oldPrefix+table.name)+" TO "+name)
	}
	if _, err := cn.ExecContext(ctx, "RENAME TABLE "+strings.Join(renames, ", ")); err != nil {
		return fmt.Errorf("restore retained request-ID tables: %w", err)
	}
	return nil
}

func requireOldLayout(ctx context.Context, cn *sql.Conn) error {
	if err := requireNoTables(ctx, cn, oldPrefix); err != nil {
		return err
	}
	for _, table := range requestTables {
		if err := validateRequestLayout(ctx, cn, "", table, false); err != nil {
			return err
		}
	}
	return nil
}

func requireNoTables(ctx context.Context, cn *sql.Conn, prefix string) error {
	for _, table := range requestTables {
		var count int
		name := prefix + table.name
		if err := cn.QueryRowContext(ctx, `SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = DATABASE() AND table_name = ?`, name).Scan(&count); err != nil {
			return err
		}
		if count != 0 {
			return fmt.Errorf("reserved migration table %s already exists; inspect the documented restart states", name)
		}
	}
	return nil
}

func validateRequestLayout(ctx context.Context, cn *sql.Conn, prefix string, table requestTable, numeric bool) error {
	name := prefix + table.name
	var engine sql.NullString
	if err := cn.QueryRowContext(ctx, `SELECT engine FROM information_schema.tables WHERE table_schema = DATABASE() AND table_name = ?`, name).Scan(&engine); err != nil || engine.String != "InnoDB" {
		return fmt.Errorf("%s must be a present InnoDB table (found %q, read error %v)", name, engine.String, err)
	}
	for _, id := range table.ids {
		var colType, nullable string
		if err := cn.QueryRowContext(ctx, `SELECT column_type, is_nullable FROM information_schema.columns WHERE table_schema = DATABASE() AND table_name = ? AND column_name = ?`, name, id.name).Scan(&colType, &nullable); err != nil {
			return fmt.Errorf("inspect %s.%s: %w", name, id.name, err)
		}
		wantBigint := numeric || table.name == "project_log" && id.name == "request_id"
		signedBigInt := colType == "bigint" || strings.HasPrefix(colType, "bigint(") && strings.HasSuffix(colType, ")")
		matchesType := signedBigInt && wantBigint || !wantBigint && (strings.HasPrefix(colType, "varchar(") || strings.HasPrefix(colType, "varbinary("))
		if nullable != "NO" || !matchesType {
			return fmt.Errorf("unexpected schema for %s.%s: %s, nullable %s", name, id.name, colType, nullable)
		}
	}
	return nil
}

func rejectUnsupportedDependencies(ctx context.Context, cn *sql.Conn) error {
	for _, table := range requestTables {
		var count int
		err := cn.QueryRowContext(ctx, `SELECT
			(SELECT COUNT(*) FROM information_schema.triggers WHERE event_object_schema = DATABASE() AND event_object_table = ?) +
			(SELECT COUNT(*) FROM information_schema.key_column_usage WHERE
				(referenced_table_name IS NOT NULL AND table_schema = DATABASE() AND table_name = ?)
				OR (referenced_table_schema = DATABASE() AND referenced_table_name = ?))`, table.name, table.name, table.name).Scan(&count)
		if err != nil {
			return err
		}
		if count != 0 {
			return fmt.Errorf("%s has triggers or foreign keys not transferable by CREATE TABLE LIKE", table.name)
		}
	}
	return nil
}

func auditRequestIDs(ctx context.Context, cn *sql.Conn, prefix string, numeric bool) error {
	for _, table := range requestTables {
		if err := validateRequestLayout(ctx, cn, prefix, table, numeric); err != nil {
			return err
		}
	}
	for _, table := range requestTables {
		for _, column := range table.ids {
			if err := auditRequestColumn(ctx, cn, prefix, table, column, numeric); err != nil {
				return err
			}
		}
	}
	return nil
}

func auditRequestColumn(ctx context.Context, cn *sql.Conn, prefix string, table requestTable, column requestColumn, numeric bool) error {
	tableName := prefix + table.name
	name := quoteIdentifier(tableName)
	col := "src." + quoteIdentifier(column.name)
	queue := "src." + quoteIdentifier(table.queue)
	// MySQL 8 regular expressions reject binary operands. Only the digit test
	// uses ASCII conversion; byte length, prefix and max are checked as bytes.
	text := "CAST(" + col + " AS BINARY)"
	valid := "(OCTET_LENGTH(" + text + ") BETWEEN 1 AND 19 AND ASCII(" + text + ") BETWEEN 49 AND 57 AND " +
		"NOT REGEXP_LIKE(CONVERT(" + text + " USING ascii), '[^0-9]', 'c') AND " +
		"(OCTET_LENGTH(" + text + ") < 19 OR " + text + " <= BINARY '9223372036854775807'))"
	absence := "FALSE"
	if column.allowAbsence {
		if numeric {
			absence = col + " = 0"
		} else {
			absence = "OCTET_LENGTH(" + col + ") = 0"
		}
	}
	where := col + " IS NULL OR NOT (" + absence + " OR " + valid + ")"
	problem := "has a malformed, absent required, or out-of-range request ID"
	if column.requireOwner {
		candidate := text
		if numeric {
			candidate = col
		}
		where += " OR (NOT (" + absence + ") AND NOT EXISTS (SELECT 1 FROM " + quoteIdentifier(prefix+"request") +
			" AS r WHERE r.queue = " + queue + " AND r.id = " + candidate +
			" AND CAST(r.queue AS BINARY) = CAST(" + queue + " AS BINARY) AND CAST(r.id AS BINARY) = " + text + "))"
		problem += " or is missing its exact same-queue owning request"
	}
	var bad bool
	if err := cn.QueryRowContext(ctx, "SELECT EXISTS (SELECT 1 FROM "+name+" AS src WHERE "+where+")").Scan(&bad); err != nil {
		return fmt.Errorf("audit %s.%s: %w", tableName, column.name, err)
	}
	if bad {
		return fmt.Errorf("%s.%s %s", tableName, column.name, problem)
	}
	return nil
}

func copyRequestTable(ctx context.Context, cn *sql.Conn, table requestTable) error {
	src, dst := quoteIdentifier(table.name), quoteIdentifier(stagePrefix+table.name)
	if _, err := cn.ExecContext(ctx, "CREATE TABLE "+dst+" LIKE "+src); err != nil {
		return err
	}
	changes := make([]string, 0, len(table.ids))
	for _, id := range table.ids {
		change := "MODIFY COLUMN " + quoteIdentifier(id.name) + " BIGINT NOT NULL"
		if id.defaultZero {
			change += " DEFAULT 0"
		}
		changes = append(changes, change)
	}
	if _, err := cn.ExecContext(ctx, "ALTER TABLE "+dst+" "+strings.Join(changes, ", ")); err != nil {
		return err
	}
	columns, values, _, err := requestProjection(ctx, cn, table, table.name, "src.")
	if err != nil {
		return err
	}
	_, err = cn.ExecContext(ctx, "INSERT INTO "+dst+" ("+strings.Join(columns, ", ")+") SELECT "+strings.Join(values, ", ")+" FROM "+src+" AS src")
	return err
}

func verifyNonRequestColumns(ctx context.Context, cn *sql.Conn, table requestTable, source, target string) error {
	// A later directory/queue migration may have changed columns without
	// changing their values. Restoring an old snapshot must not undo it.
	args := []any{source, target, target, source}
	placeholders := make([]string, 0, len(table.ids))
	for _, id := range table.ids {
		placeholders = append(placeholders, "?")
		args = append(args, id.name)
	}
	var differs bool
	err := cn.QueryRowContext(ctx, `SELECT
		(SELECT COUNT(*) FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name=?) <>
		(SELECT COUNT(*) FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name=?)
		OR EXISTS (SELECT 1 FROM information_schema.columns AS src
			LEFT JOIN information_schema.columns AS dst ON dst.table_schema=src.table_schema AND dst.table_name=? AND dst.column_name=src.column_name
			WHERE src.table_schema=DATABASE() AND src.table_name=? AND src.column_name NOT IN (`+strings.Join(placeholders, ",")+`)
			AND (dst.column_name IS NULL OR src.ordinal_position <> dst.ordinal_position OR src.column_type <> dst.column_type
				OR src.is_nullable <> dst.is_nullable OR src.column_key <> dst.column_key OR src.extra <> dst.extra
				OR NOT (src.column_default <=> dst.column_default) OR NOT (src.collation_name <=> dst.collation_name)))`, args...).Scan(&differs)
	if err != nil {
		return err
	}
	if differs {
		return fmt.Errorf("%s non-request columns differ between original and numeric layouts", table.name)
	}
	return nil
}

func verifyRequestCopy(ctx context.Context, cn *sql.Conn, table requestTable, from, to string) error {
	if err := verifyNonRequestColumns(ctx, cn, table, from+table.name, to+table.name); err != nil {
		return err
	}
	source, target := quoteIdentifier(from+table.name), quoteIdentifier(to+table.name)
	columns, values, primary, err := requestProjection(ctx, cn, table, from+table.name, "src.")
	if err != nil {
		return err
	}
	var match, equals []string
	for i, name := range columns {
		destination := "dst." + name
		if primary[i] {
			match = append(match, destination+" = "+values[i])
		}
		equals = append(equals, "CAST("+destination+" AS BINARY) <=> CAST("+values[i]+" AS BINARY)")
	}
	var sourceRows, targetRows int64
	if err := cn.QueryRowContext(ctx, "SELECT (SELECT COUNT(*) FROM "+source+"), (SELECT COUNT(*) FROM "+target+")").Scan(&sourceRows, &targetRows); err != nil {
		return err
	}
	if sourceRows != targetRows {
		return fmt.Errorf("%s row count differs between original (%d) and numeric (%d) layouts", table.name, sourceRows, targetRows)
	}
	var differs bool
	if err := cn.QueryRowContext(ctx, "SELECT EXISTS (SELECT 1 FROM "+source+" AS src WHERE NOT EXISTS (SELECT 1 FROM "+target+
		" AS dst WHERE "+strings.Join(match, " AND ")+" AND "+strings.Join(equals, " AND ")+"))").Scan(&differs); err != nil {
		return err
	}
	if differs {
		return fmt.Errorf("%s row values differ between original and numeric layouts", table.name)
	}
	return nil
}

func requestProjection(ctx context.Context, cn *sql.Conn, table requestTable, sourceName, qualifier string) ([]string, []string, []bool, error) {
	rows, err := cn.QueryContext(ctx, `SELECT column_name, generation_expression, column_key FROM information_schema.columns WHERE table_schema = DATABASE() AND table_name = ? ORDER BY ordinal_position`, sourceName)
	if err != nil {
		return nil, nil, nil, err
	}
	defer func() { _ = rows.Close() }()
	var columns, values []string
	var primary []bool
	var hasPrimary bool
	for rows.Next() {
		var col, generated, key string
		if err := rows.Scan(&col, &generated, &key); err != nil {
			return nil, nil, nil, err
		}
		if generated != "" {
			// The shipped tables use only stored columns. Do not guess how a
			// deployment-local generated value depends on the retired type.
			return nil, nil, nil, fmt.Errorf("%s.%s is an unexpected generated column", sourceName, col)
		}
		q := quoteIdentifier(col)
		columns = append(columns, q)
		isPrimary := key == "PRI"
		primary = append(primary, isPrimary)
		hasPrimary = hasPrimary || isPrimary
		expression := qualifier + q
		for _, id := range table.ids {
			if id.name != col {
				continue
			}
			expression = "CAST(" + qualifier + q + " AS SIGNED)"
			if id.allowAbsence {
				expression = "CASE WHEN OCTET_LENGTH(" + qualifier + q + ") = 0 THEN 0 ELSE " + expression + " END"
			}
		}
		values = append(values, expression)
	}
	if err := rows.Err(); err != nil {
		return nil, nil, nil, err
	}
	if !hasPrimary {
		return nil, nil, nil, fmt.Errorf("%s is missing its primary key", sourceName)
	}
	return columns, values, primary, nil
}

func quoteIdentifier(name string) string {
	return "`" + strings.ReplaceAll(name, "`", "``") + "`"
}
