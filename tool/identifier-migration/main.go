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

// identifier-migration audits or upgrades one known domain schema on MySQL 8.
package main

import (
	"context"
	"database/sql"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/go-sql-driver/mysql"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := runMigration(ctx, os.Args[1:], os.Getenv("IDENTIFIER_MIGRATION_MYSQL_DSN"), os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func runMigration(ctx context.Context, args []string, dsn string, out io.Writer) error {
	flags := flag.NewFlagSet("identifier-migration", flag.ContinueOnError)
	scope := flags.String("scope", "", "counter, gateway, orchestrator, stovepipe, or tango")
	database := flags.String("database", "", "expected database name, also required in the MySQL DSN")
	mode := flags.String("mode", "audit", "audit, apply, or verify")
	maintenance := flags.Bool("maintenance-window", false, "confirm writers are stopped and a verified restore point exists")
	if err := flags.Parse(args); err != nil {
		return err
	}
	tables, ok := scopes[*scope]
	if !ok || flags.NArg() != 0 || *database == "" || (*mode != "audit" && *mode != "apply" && *mode != "verify") {
		return fmt.Errorf("specify a known -scope, -database and -mode (audit, apply, or verify)")
	}
	if *mode == "apply" && !*maintenance {
		return fmt.Errorf("apply requires -maintenance-window")
	}
	cfg, err := mysql.ParseDSN(dsn)
	if err != nil || cfg.DBName != *database || cfg.MultiStatements {
		return fmt.Errorf("IDENTIFIER_MIGRATION_MYSQL_DSN must select the expected database and disable multi-statements")
	}
	connector, err := mysql.NewConnector(cfg)
	if err != nil {
		return fmt.Errorf("configure MySQL connector: %w", err)
	}
	db := sql.OpenDB(connector)
	defer db.Close()
	conn, err := db.Conn(ctx)
	if err != nil {
		return fmt.Errorf("connect to MySQL: %w", err)
	}
	defer conn.Close()

	if *mode == "apply" {
		if _, err := conn.ExecContext(ctx, `SET SESSION sql_mode = 'STRICT_ALL_TABLES,NO_ENGINE_SUBSTITUTION'`); err != nil {
			return fmt.Errorf("require strict DDL: %w", err)
		}
	}
	updates, err := auditTables(ctx, conn, tables, *mode == "verify")
	if err != nil {
		return err
	}
	if *mode == "apply" {
		for _, update := range updates {
			statement := "ALTER TABLE " + quoteIdentifier(update.name) + " " + strings.Join(update.clauses, ", ")
			if _, err := conn.ExecContext(ctx, statement); err != nil {
				return fmt.Errorf("alter %s (earlier tables may have committed; keep writers stopped): %w", update.name, err)
			}
			fmt.Fprintf(out, "Upgraded %s\n", update.name)
		}
		if _, err := auditTables(ctx, conn, tables, true); err != nil {
			return fmt.Errorf("verify applied schema (keep writers stopped): %w", err)
		}
	}
	fmt.Fprintf(out, "%s %s in %s: %d tables checked, %d required a change\n", *scope, *mode, *database, len(tables), len(updates))
	return nil
}
