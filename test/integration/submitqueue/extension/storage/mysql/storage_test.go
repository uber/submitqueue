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
	"testing"

	orchstorage "github.com/uber/submitqueue/submitqueue/orchestrator/extension/storage"
	"go.uber.org/mock/gomock"

	_ "github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	"github.com/uber-go/tally"
	gwstorage "github.com/uber/submitqueue/submitqueue/gateway/extension/storage"
	gwstoragemock "github.com/uber/submitqueue/submitqueue/gateway/extension/storage/mock"
	gwmysqlstorage "github.com/uber/submitqueue/submitqueue/gateway/extension/storage/mysql"
	orchstoragemock "github.com/uber/submitqueue/submitqueue/orchestrator/extension/storage/mock"
	mysqlstorage "github.com/uber/submitqueue/submitqueue/orchestrator/extension/storage/mysql"
	storagesuite "github.com/uber/submitqueue/test/integration/submitqueue/extension/storage"
	"github.com/uber/submitqueue/test/testutil"
)

// MySQLStorageIntegrationSuite tests the MySQL storage implementation
// by embedding the shared contract suite.
type MySQLStorageIntegrationSuite struct {
	storagesuite.StorageContractSuite
	stack *testutil.ComposeStack
	db    *sql.DB
	log   *testutil.TestLogger
}

func TestMySQLStorageIntegration(t *testing.T) {
	suite.Run(t, new(MySQLStorageIntegrationSuite))
}

func (s *MySQLStorageIntegrationSuite) SetupSuite() {
	t := s.T()
	ctx := context.Background()
	s.log = testutil.NewTestLogger(t)

	s.log.Logf("Starting MySQL Storage integration test suite using docker-compose")

	// Use docker-compose to start MySQL (schema applied programmatically)
	s.stack = testutil.NewComposeStack(
		t,
		s.log,
		ctx,
		"docker-compose.yml",
		"ext-submitqueue-storage-mysql", // Test context for meaningful container names
	)

	// Start the compose stack (MySQL only, no schema)
	err := s.stack.Up()
	require.NoError(t, err, "failed to start compose stack")

	s.log.Logf("Compose stack started successfully")

	// Connect to MySQL for schema application
	s.db, err = s.stack.ConnectMySQLService("mysql")
	require.NoError(t, err, "failed to connect to MySQL")

	// Apply schemas programmatically from directory
	testutil.ApplySchema(t, s.log, s.db, testutil.SchemaDir("submitqueue/orchestrator/extension/storage/mysql/schema"))
	testutil.ApplySchema(t, s.log, s.db, testutil.SchemaDir("submitqueue/gateway/extension/storage/mysql/schema"))

	s.log.Logf("Schemas applied successfully")

	// Create storage instance using the existing database connection
	store, err := mysqlstorage.NewStorage(s.db, tally.NoopScope)
	require.NoError(t, err, "failed to create storage")

	gwStore, err := gwmysqlstorage.NewStorage(s.db, tally.NoopScope, gwmysqlstorage.WithQueueRequestStatusRecords())
	require.NoError(t, err, "failed to create gateway storage")

	// Provide the storage backend to the contract suite through the
	// queue-scoped factory adapter.
	s.SetContext(ctx)
	factory := orchstoragemock.NewMockFactory(gomock.NewController(t))
	factory.EXPECT().For(gomock.Any()).DoAndReturn(func(config orchstorage.Config) (orchstorage.Storage, error) { return store.For(config.QueueName) }).AnyTimes()
	s.SetFactory(factory)
	gatewayFactory := gwstoragemock.NewMockFactory(gomock.NewController(t))
	gatewayFactory.EXPECT().For(gomock.Any()).DoAndReturn(func(config gwstorage.Config) (gwstorage.Storage, error) { return gwStore.For(config.QueueName) }).AnyTimes()
	s.SetGatewayFactory(gatewayFactory)
	s.SetLogger(s.log)

	t.Cleanup(func() {
		if s.db != nil {
			s.log.Logf("Closing MySQL connection")
			s.db.Close()
		}
	})

	s.log.Logf("MySQL Storage integration test suite ready")
}

func (s *MySQLStorageIntegrationSuite) TearDownSuite() {
	s.log.Logf("Tearing down MySQL Storage integration test suite")
	// Cleanup handled automatically by testutil.ComposeStack
}
