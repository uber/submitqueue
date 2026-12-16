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
	"strings"
	"testing"
)

func TestMigrationModeGuards(t *testing.T) {
	for _, mode := range []string{"apply", "rollback", "reset-staging"} {
		t.Run(mode, func(t *testing.T) {
			if err := runMigration(t.Context(), mode, false, ""); err == nil || !strings.Contains(err.Error(), "-confirm-offline") {
				t.Fatalf("expected offline guard before connection, got %v", err)
			}
		})
	}
	if err := runMigration(t.Context(), "audit", false, "user@tcp(127.0.0.1:3306)/"); err == nil || !strings.Contains(err.Error(), "must select a database") {
		t.Fatalf("expected explicit schema guard, got %v", err)
	}
	if err := runMigration(t.Context(), "unknown", true, ""); err == nil || !strings.Contains(err.Error(), "invalid -mode") {
		t.Fatalf("expected mode guard, got %v", err)
	}
}
