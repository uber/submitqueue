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

// request-uri-migration audits or prepares gateway URI membership data; it never cuts over.
package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"github.com/uber/submitqueue/platform/base/change/identity"
	"github.com/uber/submitqueue/submitqueue/gateway/extension/storage/mysql/urimigration"
)

func main() {
	if err := run(os.Args[1:], os.Getenv, os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(args []string, getenv func(string) string, out io.Writer) error {
	flags := flag.NewFlagSet("request-uri-migration", flag.ContinueOnError)
	mode := flags.String("mode", "audit", "audit, prepare, backfill, or verify-all; no live-table mutation")
	queue := flags.String("queue", "", "exact queue for a bounded audit/backfill batch")
	after := flags.String("after-request-id", "", "last fully completed request from the prior batch")
	size := flags.Int("batch-size", 100, "source summaries per batch (1..1000)")
	drained := flags.Bool("writers-drained", false, "operator attestation that every source writer is stopped/drained until cutover or abort")
	dsnEnv := flags.String("dsn-env", "SQ_URI_MIGRATION_DSN", "environment variable holding the scoped MySQL DSN")
	timeout := flags.Duration("timeout", 5*time.Minute, "maximum duration of this invocation")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return fmt.Errorf("unexpected positional arguments")
	}
	switch *mode {
	case "audit":
	case "prepare", "backfill", "verify-all":
		if !*drained {
			return fmt.Errorf("%s requires explicit --writers-drained; this tool does not stop writers", *mode)
		}
	default:
		return fmt.Errorf("unknown mode %q", *mode)
	}
	if (*mode == "audit" || *mode == "backfill") && (*queue == "" || *size < 1 || *size > 1000) {
		return fmt.Errorf("batch requires a queue and batch-size in 1..1000")
	}
	if *timeout <= 0 {
		return fmt.Errorf("timeout must be positive")
	}
	dsn := getenv(*dsnEnv)
	if dsn == "" {
		return fmt.Errorf("DSN environment variable %q is empty", *dsnEnv)
	}
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		return fmt.Errorf("open migration database: %w", err)
	}
	defer db.Close()
	db.SetMaxOpenConns(2)
	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()
	migration, err := urimigration.New(db, identity.Builtins())
	if err != nil {
		return err
	}
	encoder := json.NewEncoder(out)
	switch *mode {
	case "prepare":
		if err := migration.Prepare(ctx); err != nil {
			return err
		}
		return encoder.Encode(map[string]string{"staging_table": urimigration.StagingTable, "result": "prepared; live schema unchanged"})
	case "audit", "backfill":
		if *mode == "audit" {
			if err := migration.AuditLegacy(ctx, *queue); err != nil {
				return err
			}
		}
		cursor := *after
		for {
			progress, err := migration.Batch(ctx, *queue, cursor, *size, *mode == "backfill")
			if encodeErr := encoder.Encode(progress); encodeErr != nil {
				return encodeErr
			}
			if err != nil || progress.Done {
				return err
			}
			cursor = progress.AfterRequestID
		}
	case "verify-all":
		queues, err := migration.Queues(ctx)
		if err != nil {
			return err
		}
		for _, queue := range queues {
			if err := migration.Verify(ctx, queue); err != nil {
				return err
			}
		}
		return encoder.Encode(map[string]any{"verified_queues": queues, "result": "verified while writers remain drained; no cutover performed"})
	}
	return fmt.Errorf("unreachable migration mode")
}
