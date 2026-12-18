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
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/go-sql-driver/mysql"
	"github.com/uber/submitqueue/tool/stovepiperequestids"
)

func main() {
	mode := flag.String("mode", "audit", "audit, apply, rollback, or reset-staging")
	offline := flag.Bool("confirm-offline", false, "confirm backup and complete producer, consumer, and writer stop")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := runMigration(ctx, *mode, *offline, os.Getenv("STOVEPIPE_MIGRATION_DSN")); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	fmt.Printf("request-ID migration %s completed\n", *mode)
}

func runMigration(ctx context.Context, mode string, offline bool, dsn string) error {
	if mode != "audit" && mode != "apply" && mode != "rollback" && mode != "reset-staging" {
		return fmt.Errorf("invalid -mode %q", mode)
	}
	if mode != "audit" && !offline {
		return fmt.Errorf("%s requires -confirm-offline", mode)
	}
	if dsn == "" {
		return fmt.Errorf("set STOVEPIPE_MIGRATION_DSN to the target Stovepipe MySQL database")
	}
	config, err := mysql.ParseDSN(dsn)
	if err != nil || config.DBName == "" {
		return fmt.Errorf("migration DSN must select a database")
	}
	config.MultiStatements = false
	connector, err := mysql.NewConnector(config)
	if err != nil {
		return err
	}
	db := sql.OpenDB(connector)
	defer func() { _ = db.Close() }()
	return stovepiperequestids.Run(ctx, db, mode)
}
