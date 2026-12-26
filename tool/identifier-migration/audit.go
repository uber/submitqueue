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
	"context"
	"database/sql"
	"fmt"
	"strings"
)

type tableUpdate struct {
	name    string
	clauses []string
}

func auditTables(ctx context.Context, conn *sql.Conn, tables []migrationTable, verify bool) ([]tableUpdate, error) {
	var updates []tableUpdate
	for _, table := range tables {
		update := tableUpdate{name: table.name}
		var engine sql.NullString
		if err := conn.QueryRowContext(ctx, `SELECT ENGINE FROM information_schema.TABLES
			WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ?`, table.name).Scan(&engine); err != nil {
			return nil, fmt.Errorf("inspect table %s: %w", table.name, err)
		}
		if engine.String != "InnoDB" {
			return nil, fmt.Errorf("table %s must be InnoDB", table.name)
		}
		for _, column := range table.columns {
			current, err := auditColumn(ctx, conn, table.name, column)
			if err != nil {
				return nil, err
			}
			if !current {
				if verify {
					return nil, fmt.Errorf("column %s.%s still needs migration", table.name, column.name)
				}
				update.clauses = append(update.clauses, fmt.Sprintf("MODIFY COLUMN %s VARCHAR(%d) CHARACTER SET ascii COLLATE ascii_bin NOT NULL", quoteIdentifier(column.name), column.width))
			}
		}
		if err := auditUniqueKeys(ctx, conn, table); err != nil {
			return nil, err
		}
		if len(update.clauses) != 0 {
			updates = append(updates, update)
		}
	}
	return updates, nil
}

func auditColumn(ctx context.Context, conn *sql.Conn, table string, column columnWidth) (bool, error) {
	var dataType, nullable, extra, comment string
	var charset, collation, defaultValue sql.NullString
	var width sql.NullInt64
	if err := conn.QueryRowContext(ctx, `SELECT DATA_TYPE, CHARACTER_MAXIMUM_LENGTH, CHARACTER_SET_NAME,
		COLLATION_NAME, IS_NULLABLE, COLUMN_DEFAULT, EXTRA, COLUMN_COMMENT FROM information_schema.COLUMNS
		WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ? AND COLUMN_NAME = ?`, table, column.name).
		Scan(&dataType, &width, &charset, &collation, &nullable, &defaultValue, &extra, &comment); err != nil {
		return false, fmt.Errorf("inspect column %s.%s: %w", table, column.name, err)
	}
	if (dataType != "varchar" && dataType != "varbinary") || nullable != "NO" || defaultValue.Valid || extra != "" || comment != "" {
		return false, fmt.Errorf("unexpected definition for %s.%s; refusing to change it", table, column.name)
	}

	quoted := quoteIdentifier(column.name)
	var invalid bool
	// Match raw bytes via hex; a source collation must not admit uppercase or Unicode lookalikes.
	query := fmt.Sprintf(`SELECT EXISTS (SELECT 1 FROM %s WHERE OCTET_LENGTH(%s) NOT BETWEEN 1 AND ?
		OR NOT REGEXP_LIKE(CONVERT(HEX(%s) USING ascii), '^(2D|5F|3[0-9]|6[1-9A-F]|7[0-9A])+$', 'c'))`, quoteIdentifier(table), quoted, quoted)
	if err := conn.QueryRowContext(ctx, query, column.width).Scan(&invalid); err != nil {
		return false, fmt.Errorf("scan invalid values in %s.%s: %w", table, column.name, err)
	}
	if invalid {
		return false, fmt.Errorf("%s.%s has values outside 1–%d ASCII characters from [a-z0-9_-]", table, column.name, column.width)
	}
	return dataType == "varchar" && width.Int64 == int64(column.width) && charset.String == "ascii" && collation.String == "ascii_bin", nil
}

func auditUniqueKeys(ctx context.Context, conn *sql.Conn, table migrationTable) error {
	keys, err := uniqueKeyGroups(ctx, conn, table)
	if err != nil {
		return err
	}
	for _, key := range keys {
		var duplicates bool
		query := fmt.Sprintf("SELECT EXISTS (SELECT 1 FROM %s WHERE %s GROUP BY %s HAVING COUNT(*) > 1)",
			quoteIdentifier(table.name), strings.Join(key.present, " AND "), strings.Join(key.groupBy, ", "))
		if err := conn.QueryRowContext(ctx, query).Scan(&duplicates); err != nil {
			return fmt.Errorf("scan key collisions in %s.%s: %w", table.name, key.name, err)
		}
		if duplicates {
			return fmt.Errorf("key collision with target collation in %s.%s", table.name, key.name)
		}
	}
	return nil
}

type uniqueKeyGroup struct {
	name    string
	groupBy []string
	present []string
}

func uniqueKeyGroups(ctx context.Context, conn *sql.Conn, table migrationTable) ([]uniqueKeyGroup, error) {
	rows, err := conn.QueryContext(ctx, `SELECT INDEX_NAME, COLUMN_NAME, SUB_PART FROM information_schema.STATISTICS
		WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ? AND NON_UNIQUE = 0 ORDER BY INDEX_NAME, SEQ_IN_INDEX`, table.name)
	if err != nil {
		return nil, fmt.Errorf("inspect unique keys in %s: %w", table.name, err)
	}
	defer rows.Close()
	var keys []uniqueKeyGroup
	var hasPrimary bool
	for rows.Next() {
		var index string
		var column sql.NullString
		var prefix sql.NullInt64
		if err := rows.Scan(&index, &column, &prefix); err != nil {
			return nil, fmt.Errorf("read unique key in %s: %w", table.name, err)
		}
		if !column.Valid || prefix.Valid {
			return nil, fmt.Errorf("cannot audit expression or prefix unique key %s.%s", table.name, index)
		}
		hasPrimary = hasPrimary || index == "PRIMARY"
		if len(keys) == 0 || keys[len(keys)-1].name != index {
			keys = append(keys, uniqueKeyGroup{name: index})
		}
		key := &keys[len(keys)-1]
		quoted := quoteIdentifier(column.String)
		key.present = append(key.present, quoted+" IS NOT NULL")
		group := quoted
		for _, changed := range table.columns {
			if changed.name == column.String {
				group = "CONVERT(" + quoted + " USING ascii) COLLATE ascii_bin"
				break
			}
		}
		key.groupBy = append(key.groupBy, group)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read unique keys in %s: %w", table.name, err)
	}
	if !hasPrimary {
		return nil, fmt.Errorf("table %s has no primary key", table.name)
	}
	return keys, nil
}

func quoteIdentifier(value string) string {
	return "`" + strings.ReplaceAll(value, "`", "``") + "`"
}
