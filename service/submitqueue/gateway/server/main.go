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

package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"github.com/uber-go/tally"
	pb "github.com/uber/submitqueue/api/submitqueue/gateway/protopb"
	"github.com/uber/submitqueue/platform/base/change/reviewuri"
	"github.com/uber/submitqueue/platform/extension/consumergate"
	consumergatefile "github.com/uber/submitqueue/platform/extension/consumergate/file"
	consumergatenoop "github.com/uber/submitqueue/platform/extension/consumergate/noop"
	"github.com/uber/submitqueue/platform/extension/counter"
	mysqlcounter "github.com/uber/submitqueue/platform/extension/counter/mysql"
	queueMySQL "github.com/uber/submitqueue/platform/extension/messagequeue/mysql"
	"github.com/uber/submitqueue/platform/lifecycle"
	"github.com/uber/submitqueue/service/logging"
	servicemq "github.com/uber/submitqueue/service/messagequeue"
	"github.com/uber/submitqueue/service/submitqueue/core"
	"github.com/uber/submitqueue/service/submitqueue/gateway/server/mapper"
	yamlqueueconfig "github.com/uber/submitqueue/submitqueue/extension/queueconfig/yaml"
	"github.com/uber/submitqueue/submitqueue/gateway/controller"
	requestcore "github.com/uber/submitqueue/submitqueue/gateway/core/request"
	storage "github.com/uber/submitqueue/submitqueue/gateway/extension/storage"
	mysqlstorage "github.com/uber/submitqueue/submitqueue/gateway/extension/storage/mysql"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/reflection"
	"google.golang.org/grpc/status"
)

// GatewayServer wraps the controller and implements the gRPC service interface
type GatewayServer struct {
	pb.UnimplementedSubmitQueueGatewayServer
	pingController           controller.PingController
	landController           controller.LandController
	cancelController         controller.CancelController
	requestSummaryController controller.RequestSummaryController
	reviewRequestsController controller.ReviewRequestsController
	listController           controller.ListController
	listQueuesController     controller.ListQueuesController
	queueStatusController    controller.QueueStatusController
	requestHistoryController controller.RequestHistoryController
}

// Ping delegates to the controller
func (s *GatewayServer) Ping(ctx context.Context, req *pb.PingRequest) (*pb.PingResponse, error) {
	return s.pingController.Ping(ctx, req)
}

// Land maps the wire request to an entity, delegates to the controller, and maps
// the result back to the wire response.
func (s *GatewayServer) Land(ctx context.Context, req *pb.LandRequest) (*pb.LandResponse, error) {
	landReq, err := mapper.ProtoToLandRequest(req)
	if err != nil {
		return nil, err
	}
	result, err := s.landController.Land(ctx, landReq)
	if err != nil {
		return nil, err
	}
	return &pb.LandResponse{Sqid: result.ID}, nil
}

// Cancel maps the wire request to an entity, delegates to the controller, and
// returns an empty response on success.
func (s *GatewayServer) Cancel(ctx context.Context, req *pb.CancelRequest) (*pb.CancelResponse, error) {
	if err := s.cancelController.Cancel(ctx, mapper.ProtoToCancelRequest(req)); err != nil {
		return nil, err
	}
	return &pb.CancelResponse{}, nil
}

// GetRequestSummaryByID maps the wire request to an entity, delegates to the controller, and maps the result back to the wire response.
func (s *GatewayServer) GetRequestSummaryByID(ctx context.Context, req *pb.GetRequestSummaryByIDRequest) (*pb.GetRequestSummaryByIDResponse, error) {
	summary, err := s.requestSummaryController.GetRequestSummaryByID(ctx, mapper.ProtoToGetRequestSummaryByIDRequest(req))
	if err != nil {
		return nil, err
	}
	return &pb.GetRequestSummaryByIDResponse{Request: mapper.RequestSummaryToProto(summary)}, nil
}

// GetRequestSummaryByChangeURI maps the wire request to an entity, delegates to the controller, and maps the results back to the wire response.
func (s *GatewayServer) GetRequestSummaryByChangeURI(ctx context.Context, req *pb.GetRequestSummaryByChangeURIRequest) (*pb.GetRequestSummaryByChangeURIResponse, error) {
	summaries, err := s.requestSummaryController.GetRequestSummaryByChangeURI(ctx, mapper.ProtoToGetRequestSummaryByChangeURIRequest(req))
	if err != nil {
		return nil, err
	}
	return &pb.GetRequestSummaryByChangeURIResponse{Requests: mapper.RequestSummariesToProto(summaries)}, nil
}

// ListReviewRequests returns a scoped page of indexed review submissions.
func (s *GatewayServer) ListReviewRequests(ctx context.Context, req *pb.ListReviewRequestsRequest) (*pb.ListReviewRequestsResponse, error) {
	result, err := s.reviewRequestsController.ListReviewRequests(ctx, mapper.ProtoToListReviewRequestsRequest(req))
	if err != nil {
		return nil, err
	}
	return mapper.ListReviewRequestsResultToProto(result), nil
}

// List maps the wire request to an entity, delegates to the controller, and maps the result back to the wire response.
func (s *GatewayServer) List(ctx context.Context, req *pb.ListRequest) (*pb.ListResponse, error) {
	result, err := s.listController.List(ctx, mapper.ProtoToListRequest(req))
	if err != nil {
		return nil, err
	}
	return mapper.ListResultToProto(result), nil
}

func (s *GatewayServer) ListQueues(ctx context.Context, _ *pb.ListQueuesRequest) (*pb.ListQueuesResponse, error) {
	queues, err := s.listQueuesController.ListQueues(ctx)
	if err != nil {
		return nil, err
	}
	return &pb.ListQueuesResponse{Queues: mapper.QueuesToProto(queues)}, nil
}

func (s *GatewayServer) GetQueueStatus(ctx context.Context, req *pb.GetQueueStatusRequest) (*pb.GetQueueStatusResponse, error) {
	snapshot, err := s.queueStatusController.GetQueueStatus(ctx, req.GetQueue())
	if err != nil {
		if controller.IsInvalidRequest(err) || controller.IsUnrecognizedQueue(err) {
			return nil, err
		}
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return nil, status.FromContextError(err).Err()
		}
		if code := status.Code(err); code == codes.PermissionDenied || code == codes.Unauthenticated {
			return nil, status.Error(code, "queue status access denied")
		}
		return nil, status.Error(codes.Unavailable, "queue status is unavailable")
	}
	return &pb.GetQueueStatusResponse{
		Queue:            snapshot.Queue,
		RejectLands:      snapshot.RejectLands,
		FreezeProcessing: snapshot.FreezeProcessing,
		ObservedAtMs:     snapshot.ObservedAtMs,
		Reason:           snapshot.Reason,
	}, nil
}

// GetRequestHistoryByID maps the wire request to an entity, delegates to the controller, and maps the result back to the wire response.
func (s *GatewayServer) GetRequestHistoryByID(ctx context.Context, req *pb.GetRequestHistoryByIDRequest) (*pb.GetRequestHistoryByIDResponse, error) {
	events, err := s.requestHistoryController.GetRequestHistoryByID(ctx, mapper.ProtoToGetRequestHistoryByIDRequest(req))
	if err != nil {
		return nil, err
	}
	return &pb.GetRequestHistoryByIDResponse{Events: mapper.HistoryEventsToProto(events)}, nil
}

// GetRequestHistoryByChangeURI maps the wire request to an entity, delegates to the controller, and maps the result back to the wire response.
func (s *GatewayServer) GetRequestHistoryByChangeURI(ctx context.Context, req *pb.GetRequestHistoryByChangeURIRequest) (*pb.GetRequestHistoryByChangeURIResponse, error) {
	histories, err := s.requestHistoryController.GetRequestHistoryByChangeURI(ctx, mapper.ProtoToGetRequestHistoryByChangeURIRequest(req))
	if err != nil {
		return nil, err
	}
	return &pb.GetRequestHistoryByChangeURIResponse{Histories: mapper.RequestHistoriesToProto(histories)}, nil
}

// gatewayStatusError maps controller errors to status codes. IsInvalidRequest
// matches every user error, so each specific user error is checked before it.
func gatewayStatusError(err error) error {
	switch {
	case controller.IsRequestNotFound(err):
		return status.Error(codes.NotFound, err.Error())
	case controller.IsTooManyChangeRequests(err):
		return status.Error(codes.ResourceExhausted, err.Error())
	case controller.IsInternalConsistency(err):
		return status.Error(codes.Internal, err.Error())
	case controller.IsQueuePaused(err):
		return status.Error(codes.FailedPrecondition, err.Error())
	case controller.IsInvalidRequest(err), controller.IsUnrecognizedQueue(err):
		return status.Error(codes.InvalidArgument, err.Error())
	default:
		return err
	}
}

func main() {
	code := 0
	if err := run(); err != nil {
		if errors.Is(err, context.Canceled) {
			fmt.Println("Gateway server stopped by signal")

			// Return 143 (128 + SIGTERM) as per POSIX standard if the application receives any termination signal from the OS. Ideally we should return 128+SIGINT for SIGINT and 128+SIGTERM for SIGTERM,
			// but it will require a special processing not yet available in the standard library.
			code = 128 + int(syscall.SIGTERM)
		} else {
			fmt.Fprintf(os.Stderr, "Gateway server failure: %v\n", err)
			// TODO: classify errors and implement a binary protocol for exit codes, so far 1 for everything
			code = 1
		}
	}
	os.Exit(code)
}

func run() error {
	// Set up signal handling early so retry loops can respond to SIGTERM
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	logger, err := logging.New()
	if err != nil {
		return fmt.Errorf("failed to create logger: %w", err)
	}
	defer logger.Sync()

	// Initialize metrics scope
	scope := tally.NewTestScope("gateway", nil)

	// Open application database connection
	// Docker Compose healthchecks ensure MySQL is ready before service starts
	appDSN := os.Getenv("MYSQL_DSN")
	if appDSN == "" {
		return fmt.Errorf("MYSQL_DSN environment variable is required")
	}
	appDB, err := sql.Open("mysql", appDSN)
	if err != nil {
		return fmt.Errorf("failed to open app database: %w", err)
	}
	defer appDB.Close()

	// Initialize counter factory from shared app database connection
	cnt := counterFactory{db: appDB, scope: scope.SubScope("counter")}

	// Open queue database connection
	queueDSN := os.Getenv("QUEUE_MYSQL_DSN")
	if queueDSN == "" {
		return fmt.Errorf("QUEUE_MYSQL_DSN environment variable is required")
	}
	queueDB, err := sql.Open("mysql", queueDSN)
	if err != nil {
		return fmt.Errorf("failed to open queue database: %w", err)
	}
	defer queueDB.Close()
	if err := servicemq.ConfigureQueueMySQLConnectionPool(queueDB, os.Getenv("QUEUE_MYSQL_MAX_OPEN_CONNECTIONS")); err != nil {
		return fmt.Errorf("failed to configure queue database pool: %w", err)
	}

	// Load queue configurations from YAML. Path is required so the gateway
	// can reject requests for unknown queues at the edge.
	queueConfigPath := os.Getenv("QUEUE_CONFIG_PATH")
	if queueConfigPath == "" {
		return fmt.Errorf("QUEUE_CONFIG_PATH environment variable is required")
	}
	queueConfigs, err := yamlqueueconfig.NewStore(queueConfigPath)
	if err != nil {
		return fmt.Errorf("failed to load queue configs: %w", err)
	}
	queuePauses, err := core.QueuePauseStoreFromEnv(logger)
	if err != nil {
		return err
	}
	configuredQueues, err := queueConfigs.List(ctx)
	if err != nil {
		return fmt.Errorf("failed to list queue configs: %w", err)
	}
	configuredQueueNames := make([]string, 0, len(configuredQueues))
	for _, q := range configuredQueues {
		configuredQueueNames = append(configuredQueueNames, q.Name)
	}
	tenants, err := servicemq.ParseRequiredTenants(os.Getenv("MQ_TENANTS"))
	if err != nil {
		return fmt.Errorf("failed to configure queue subscribers: %w", err)
	}
	if err := validateConfiguredQueueTenants(tenants, configuredQueueNames); err != nil {
		return fmt.Errorf("failed to validate queue tenants: %w", err)
	}

	mysqlQueue, err := queueMySQL.NewQueue(queueMySQL.Params{
		DB:           queueDB,
		Logger:       logger,
		LogLevel:     os.Getenv("QUEUE_LOG_LEVEL"),
		MetricsScope: scope.SubScope("queue"),
		Tenants:      tenants,
	})
	if err != nil {
		return fmt.Errorf("failed to create queue: %w", err)
	}
	defer mysqlQueue.Close()

	logger.Info("initialized dependencies",
		zap.String("app_db", core.DescribeDSN(appDSN)),
		zap.String("queue_db", core.DescribeDSN(queueDSN)),
	)

	// Subscriber name for the log-topic consumer. It must be unique per running
	// instance: SubscriberName identifies a subscriber for partition leases, so
	// two gateway processes on the same host (sharing HOSTNAME) would otherwise
	// contend for the same lease. Append the PID to keep co-located instances
	// distinct; the PID is stable for the life of the process. Offset tracking
	// stays keyed on the shared ConsumerGroup ("gateway-log"), not this name.
	// Falls back to a time-seeded name when HOSTNAME is unset (e.g. local runs).
	hostname := os.Getenv("HOSTNAME")
	if hostname == "" {
		hostname = fmt.Sprintf("gateway-%d", time.Now().Unix())
	}
	subscriberName := fmt.Sprintf("%s-%d", hostname, os.Getpid())

	registry, err := newGatewayTopicRegistry(mysqlQueue, subscriberName)
	if err != nil {
		return fmt.Errorf("failed to create topic registry: %w", err)
	}

	// Create gRPC server with a unary interceptor that translates gateway
	// controller errors into stable transport status codes.
	grpcServer := grpc.NewServer(grpc.UnaryInterceptor(
		func(ctx context.Context, req interface{}, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (interface{}, error) {
			resp, err := handler(ctx, req)
			if err != nil {
				return nil, gatewayStatusError(err)
			}
			return resp, nil
		},
	))

	// Initialize gateway-owned storage from the shared app database connection.
	// Land creates receipt projections, request-summary and List controllers
	// read materialized views, and request-history controllers read retained
	// logs. Normal log-topic persistence and terminal DLQ repair both use the
	// materializer, which also publishes request hook events.
	store, err := mysqlstorage.NewStorage(appDB, scope.SubScope("storage"))
	if err != nil {
		return fmt.Errorf("failed to create storage: %w", err)
	}

	// Create controllers and wrap them for gRPC. Every store is queue-scoped and
	// resolves through the factory adapter; land/cancel/log share one materializer.
	storageFty := storageFactory{backend: store}
	reviewURIParser := reviewuri.Builtins()
	materializer := requestcore.NewMaterializer(storageFty, requestcore.WithReviewURIParser(reviewURIParser), requestcore.WithMetricsScope(scope), requestcore.WithHookPublishing(registry))
	pingController := controller.NewPingController(logger, scope)
	landController := controller.NewLandController(logger.Sugar(), scope, cnt, storageFty, materializer, queueConfigs, queuePauses, registry)
	cancelController := controller.NewCancelController(logger.Sugar(), scope, storageFty, materializer, registry)
	requestSummaryController := controller.NewRequestSummaryController(logger.Sugar(), scope, storageFty)
	reviewRequestsController := controller.NewReviewRequestsController(logger.Sugar(), scope, storageFty, queueConfigs, reviewURIParser)
	listController := controller.NewListController(logger.Sugar(), scope, storageFty, queueConfigs)
	listQueuesController := controller.NewListQueuesController(logger.Sugar(), scope, queueConfigs)
	queueStatusController := controller.NewQueueStatusController(logger.Sugar(), scope, queueConfigs, queuePauses)
	requestHistoryController := controller.NewRequestHistoryController(logger.Sugar(), scope, storageFty)
	gatewayServer := &GatewayServer{
		pingController:           pingController,
		landController:           landController,
		cancelController:         cancelController,
		requestSummaryController: requestSummaryController,
		reviewRequestsController: reviewRequestsController,
		listController:           listController,
		listQueuesController:     listQueuesController,
		queueStatusController:    queueStatusController,
		requestHistoryController: requestHistoryController,
	}

	pb.RegisterSubmitQueueGatewayServer(grpcServer, gatewayServer)

	// Register reflection service for debugging with grpcurl
	reflection.Register(grpcServer)

	logConsumers, err := newLogConsumers(logger.Sugar(), scope, registry, materializer, newConsumerGate(logger))
	if err != nil {
		return err
	}
	return serveGateway(ctx, cancel, grpcServer, logConsumers)
}

func serveGateway(ctx context.Context, cancel context.CancelFunc, grpcServer *grpc.Server, logConsumers lifecycle.Component) (runErr error) {
	if err := logConsumers.Start(ctx); err != nil {
		return fmt.Errorf("failed to start log consumers: %w", err)
	}
	defer func() {
		stopErr := logConsumers.Stop(context.Background())
		if stopErr != nil && runErr == context.Canceled {
			runErr = stopErr
			return
		}
		runErr = errors.Join(runErr, stopErr)
	}()

	// Listen on configurable port
	port := os.Getenv("PORT")
	if port == "" {
		port = ":8081"
	}
	listener, err := net.Listen("tcp", port)
	if err != nil {
		return fmt.Errorf("failed to listen on port %s: %w", port, err)
	}

	defer listener.Close()

	fmt.Printf("Gateway gRPC server is running on %s\n", port)
	fmt.Println("Press Ctrl+C to stop, or send a SIGTERM.")

	// Start server in a goroutine and wait for it to finish
	serverErrCh := make(chan error, 1)
	go func() {
		serverErrCh <- grpcServer.Serve(listener)
	}()

	var serverErr, shutdownErr error
	select {
	case <-ctx.Done():
		shutdownErr = ctx.Err()
		grpcServer.GracefulStop()
		serverErr = <-serverErrCh
	case serverErr = <-serverErrCh:
		cancel()
	}

	if serverErr != nil && !errors.Is(serverErr, grpc.ErrServerStopped) {
		return fmt.Errorf("GRPC server exited with error: %w", serverErr)
	}

	return shutdownErr
}

func validateConfiguredQueueTenants(tenants, configuredQueueNames []string) error {
	return servicemq.ValidateTenantSetsEqual("MQ_TENANTS", tenants, "QUEUE_CONFIG_PATH", configuredQueueNames)
}

// newConsumerGate enables the file-backed consumer gate only when
// CONSUMER_GATE_DIR is explicitly configured. The file implementation is for
// E2E and single-host development; normal service deployments use the no-op
// implementation.
func newConsumerGate(logger *zap.Logger) consumergate.Gate {
	dir := os.Getenv("CONSUMER_GATE_DIR")
	if dir == "" {
		logger.Info("consumer gate disabled")
		return consumergatenoop.New()
	}
	logger.Info("consumer gate configured", zap.String("dir", dir))
	return consumergatefile.New(dir)
}

// storageFactory adapts the MySQL storage backend's queue binding to the
// storage.Factory seam. Routing every queue to the single shared backend is
// this host's policy; a deployment that splits queues across backends swaps
// this adapter for a routing one.
type storageFactory struct {
	backend *mysqlstorage.Storage
}

// For returns the queue-scoped store aggregate bound to the queue named in config.
func (f storageFactory) For(config storage.Config) (storage.Storage, error) {
	return f.backend.For(config.QueueName)
}

// counterFactory adapts the MySQL counter backend to the counter.Factory seam.
// Routing every queue to the single shared database is this host's policy; a
// deployment that splits queues across backends swaps this adapter for a
// routing one.
type counterFactory struct {
	db    *sql.DB
	scope tally.Scope
}

// For returns the Counter bound to the queue named in config.
func (f counterFactory) For(config counter.Config) (counter.Counter, error) {
	if config.QueueName == "" {
		return nil, fmt.Errorf("queue name must not be empty")
	}
	return mysqlcounter.NewCounter(f.db, f.scope, config.QueueName), nil
}
