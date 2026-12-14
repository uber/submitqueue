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
	"flag"
	"fmt"
	"net"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"github.com/uber-go/tally"
	basehook "github.com/uber/submitqueue/api/base/hook"
	pb "github.com/uber/submitqueue/api/stovepipe/protopb"
	"github.com/uber/submitqueue/platform/consumer"
	"github.com/uber/submitqueue/platform/errs"
	genericerrs "github.com/uber/submitqueue/platform/errs/generic"
	httperrs "github.com/uber/submitqueue/platform/errs/http"
	mysqlerrs "github.com/uber/submitqueue/platform/errs/mysql"
	yarpcerrs "github.com/uber/submitqueue/platform/errs/yarpc"
	"github.com/uber/submitqueue/platform/extension/consumergate"
	consumergatenoop "github.com/uber/submitqueue/platform/extension/consumergate/noop"
	"github.com/uber/submitqueue/platform/extension/counter"
	mysqlcounter "github.com/uber/submitqueue/platform/extension/counter/mysql"
	hookext "github.com/uber/submitqueue/platform/extension/hook"
	hooknoop "github.com/uber/submitqueue/platform/extension/hook/noop"
	extqueue "github.com/uber/submitqueue/platform/extension/messagequeue"
	queueMySQL "github.com/uber/submitqueue/platform/extension/messagequeue/mysql"
	platformhook "github.com/uber/submitqueue/platform/hook"
	"github.com/uber/submitqueue/platform/progress"
	"github.com/uber/submitqueue/service/logging"
	servicemq "github.com/uber/submitqueue/service/messagequeue"
	"github.com/uber/submitqueue/service/stovepipe/server/handler"
	"github.com/uber/submitqueue/stovepipe/controller"
	"github.com/uber/submitqueue/stovepipe/controller/brokenprojectmetrics"
	"github.com/uber/submitqueue/stovepipe/controller/build"
	"github.com/uber/submitqueue/stovepipe/controller/buildanalysis"
	"github.com/uber/submitqueue/stovepipe/controller/buildsignal"
	"github.com/uber/submitqueue/stovepipe/controller/dlq"
	"github.com/uber/submitqueue/stovepipe/controller/fix"
	"github.com/uber/submitqueue/stovepipe/controller/fixtrack"
	"github.com/uber/submitqueue/stovepipe/controller/greenprojectindex"
	"github.com/uber/submitqueue/stovepipe/controller/issuetrack"
	"github.com/uber/submitqueue/stovepipe/controller/openissuemetrics"
	"github.com/uber/submitqueue/stovepipe/controller/periodicmetrics"
	"github.com/uber/submitqueue/stovepipe/controller/process"
	"github.com/uber/submitqueue/stovepipe/controller/projectanalysis"
	"github.com/uber/submitqueue/stovepipe/controller/projecttrack"
	"github.com/uber/submitqueue/stovepipe/controller/queuehealthmetrics"
	"github.com/uber/submitqueue/stovepipe/controller/record"
	"github.com/uber/submitqueue/stovepipe/controller/schedulingmetrics"
	"github.com/uber/submitqueue/stovepipe/core/hookevent"
	stovepipemq "github.com/uber/submitqueue/stovepipe/core/messagequeue"
	"github.com/uber/submitqueue/stovepipe/core/queueconfig"
	"github.com/uber/submitqueue/stovepipe/core/requestlog"
	"github.com/uber/submitqueue/stovepipe/extension/buildissue"
	buildissuenoop "github.com/uber/submitqueue/stovepipe/extension/buildissue/noop"
	"github.com/uber/submitqueue/stovepipe/extension/buildrunner"
	buildrunnerfake "github.com/uber/submitqueue/stovepipe/extension/buildrunner/fake"
	"github.com/uber/submitqueue/stovepipe/extension/fixer"
	fixernoop "github.com/uber/submitqueue/stovepipe/extension/fixer/noop"
	projectissuesnoop "github.com/uber/submitqueue/stovepipe/extension/projectissues/noop"
	projectstatusnoop "github.com/uber/submitqueue/stovepipe/extension/projectstatus/noop"
	queueconfigprovider "github.com/uber/submitqueue/stovepipe/extension/queueconfig"
	queueconfigyaml "github.com/uber/submitqueue/stovepipe/extension/queueconfig/yaml"
	"github.com/uber/submitqueue/stovepipe/extension/sourcecontrol"
	sourcecontrolfake "github.com/uber/submitqueue/stovepipe/extension/sourcecontrol/fake"
	"github.com/uber/submitqueue/stovepipe/extension/storage"
	storageMySQL "github.com/uber/submitqueue/stovepipe/extension/storage/mysql"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"
)

// fakeSourceControlFactory shares a single-commit history and promotion state per queue.
type fakeSourceControlFactory struct {
	mu      sync.Mutex
	sources map[string]sourcecontrol.SourceControl
}

func (f *fakeSourceControlFactory) For(cfg sourcecontrol.Config) (sourcecontrol.SourceControl, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.sources == nil {
		f.sources = make(map[string]sourcecontrol.SourceControl)
	}
	if source, ok := f.sources[cfg.QueueName]; ok {
		return source, nil
	}
	source := sourcecontrolfake.New(cfg, []string{fmt.Sprintf("git://%s/HEAD", cfg.QueueName)})
	f.sources[cfg.QueueName] = source
	return source, nil
}

// fakeBuildRunnerFactory is the example BuildRunner factory: every queue gets a stateless fake
// runner bound to its own config, which succeeds unless a caller embeds a failure marker in the
// head URI. A real deployment supplies a backend-specific factory (e.g. Buildkite, per queue).
type fakeBuildRunnerFactory struct{}

func (fakeBuildRunnerFactory) For(cfg buildrunner.Config) (buildrunner.BuildRunner, error) {
	return buildrunnerfake.New(cfg), nil
}

type noopReporterFactory struct{}

func (noopReporterFactory) For(consumer.Delivery) (progress.Reporter, error) {
	return noopReporter{}, nil
}

type noopReporter struct{}

func (noopReporter) Checkpoint(context.Context) error { return nil }

type noopRepairExecutorFactory struct{}

func (noopRepairExecutorFactory) For(fixer.Config) ([]fixer.Registration, error) {
	return []fixer.Registration{{ID: "noop", Executor: fixernoop.New()}}, nil
}

// hookResolver sends every event to the no-op hook. Which hooks an event goes to is host
// policy, so the resolver lives here rather than in the extension package. A deployment
// with real integrations swaps this for one that selects on the event's source and type.
type hookResolver struct{}

// For returns the hooks that run for event.
func (hookResolver) For(*basehook.HookEvent) []hookext.Hook {
	return []hookext.Hook{hooknoop.New()}
}

func main() {
	configPath := flag.String("config", "", "optional path to Stovepipe stage settings and per-queue overrides")
	flag.Parse()
	code := 0
	if err := run(*configPath); err != nil {
		if errors.Is(err, context.Canceled) {
			fmt.Println("Stovepipe server stopped by signal")

			// Return 143 (128 + SIGTERM) as per POSIX standard if the application receives any termination signal from the OS. Ideally we should return 128+SIGINT for SIGINT and 128+SIGTERM for SIGTERM,
			// but it will require a special processing not yet available in the standard library.
			code = 128 + int(syscall.SIGTERM)
		} else {
			fmt.Fprintf(os.Stderr, "Stovepipe server failure: %v\n", err)
			// TODO: classify errors and implement a binary protocol for exit codes, so far 1 for everything
			code = 1
		}
	}
	os.Exit(code)
}

func run(configPath string) error {
	// Set up signal handling early so retry loops can respond to SIGTERM
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	logger, err := logging.New()
	if err != nil {
		return fmt.Errorf("failed to create logger: %w", err)
	}
	defer logger.Sync()

	tenants, err := servicemq.ParseRequiredTenants(os.Getenv("MQ_TENANTS"))
	if err != nil {
		return fmt.Errorf("failed to configure queue subscribers: %w", err)
	}

	configs, err := queueconfigyaml.NewStore(configPath, tenants)
	if err != nil {
		return fmt.Errorf("load queue configurations: %w", err)
	}

	logEffectiveQueueConfigurations(ctx, logger, configs)

	// Initialize metrics scope
	scope := tally.NewTestScope("stovepipe", nil)

	// Storage database (request + request_uri tables).
	storageDSN := os.Getenv("STORAGE_MYSQL_DSN")
	if storageDSN == "" {
		return fmt.Errorf("STORAGE_MYSQL_DSN environment variable is required")
	}
	storageDB, err := sql.Open("mysql", storageDSN)
	if err != nil {
		return fmt.Errorf("failed to open storage database: %w", err)
	}
	defer storageDB.Close()

	store, err := storageMySQL.NewStorage(storageDB, scope.SubScope("storage"))
	if err != nil {
		return fmt.Errorf("failed to create storage: %w", err)
	}
	defer store.Close()

	// Queue database (messaging infrastructure for the process stage).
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

	subscriberName := os.Getenv("HOSTNAME")
	if subscriberName == "" {
		subscriberName = fmt.Sprintf("stovepipe-%d", time.Now().Unix())
	}

	detectorFactory := buildissuenoop.New()
	registry, err := newTopicRegistry(mysqlQueue, subscriberName)
	if err != nil {
		return fmt.Errorf("failed to create topic registry: %w", err)
	}
	if err := seedPeriodicMetrics(ctx, registry, tenants); err != nil {
		return err
	}

	// Two consumers share the topic registry but apply different error classification
	// policies. The primary consumer runs the standard classifier walk. The DLQ consumer
	// uses AlwaysRetryableProcessor so every non-nil error from a DLQ controller is
	// forced retryable — reconciliation must redeliver on any failure because the DLQ
	// subscription is a final destination (DLQ.Enabled is false on it, so there is no
	// further DLQ to fall back on). Stovepipe has no gated deployment yet, so both
	// consumers use the no-op gate.
	executionGate := consumergatenoop.New()
	primaryConsumer := consumer.New(logger.Sugar(), scope.SubScope("consumer"), registry,
		errs.NewClassifierProcessor(
			genericerrs.Classifier,
			httperrs.Classifier,
			yarpcerrs.Classifier,
			mysqlerrs.Classifier,
		),
		executionGate,
	)
	dlqConsumer := consumer.New(logger.Sugar(), scope.SubScope("consumer-dlq"), registry,
		errs.AlwaysRetryableProcessor,
		consumergatenoop.New(),
	)

	// Each factory is constructed once and threaded through every consumer of
	// it, so a real (stateful) backend introduced later is shared rather than
	// silently duplicated across controllers.
	sourceControl := &fakeSourceControlFactory{}
	brf := fakeBuildRunnerFactory{}
	repairExecutors := noopRepairExecutorFactory{}

	storageFty := storageFactory{backend: store}
	primaryCount, err := registerPrimaryControllers(
		primaryConsumer,
		logger.Sugar(),
		scope,
		storageFty,
		configs,
		registry,
		sourceControl,
		brf,
		hookResolver{},
		detectorFactory,
		repairExecutors,
		executionGate,
	)
	if err != nil {
		return err
	}
	dlqCount, err := registerDLQControllers(dlqConsumer, logger.Sugar(), scope, storageFty, registry, repairExecutors)
	if err != nil {
		return err
	}
	logger.Info("controllers registered", zap.Int("primary", primaryCount), zap.Int("dlq", dlqCount))

	// Start consumers. DLQ first because Start begins processing messages
	// immediately; if the primary consumer then fails to start, the half we
	// already started is the DLQ side, whose work is idempotent reconciliation
	// and is safe to interrupt mid-flight for rollback.
	if err := dlqConsumer.Start(ctx); err != nil {
		return fmt.Errorf("failed to start dlq consumer: %w", err)
	}
	if err := primaryConsumer.Start(ctx); err != nil {
		stopErr := dlqConsumer.Stop(30000)
		return errors.Join(fmt.Errorf("failed to start consumer: %w", err), stopErr)
	}
	logger.Info("consumers started")

	// Create gRPC server
	grpcServer := grpc.NewServer()

	// Create controllers and wrap them for gRPC
	pingController := controller.NewPingController(logger, scope)
	ingestController := controller.NewIngestController(
		logger.Sugar(),
		scope,
		counterFactory{db: storageDB, scope: scope.SubScope("counter")},
		sourceControl,
		storageFty,
		requestlog.NewMaterializer(scope),
		registry,
		tenants,
	)
	requestHistoryController := controller.NewRequestHistoryController(logger.Sugar(), scope, storageFty)
	projectStatusController := controller.NewProjectStatusController(logger.Sugar(), scope, storageFty)
	listController := controller.NewListController(logger.Sugar(), scope, storageFty, tenants)
	queueStatusController := controller.NewGetQueueStatusController(scope, storageFty, sourceControl)
	openIssuesController := controller.NewListOpenIssuesController(logger.Sugar(), scope, storageFty, tenants)
	projectsController := controller.NewListProjectsController(logger.Sugar(), scope, storageFty, tenants)
	brokenProjectsController := controller.NewListBrokenProjectsController(logger.Sugar(), scope, storageFty, tenants)
	projectHistoryController := controller.NewListProjectHistoryController(logger.Sugar(), scope, storageFty, tenants)
	requestIssuesController := controller.NewGetIssuesByRequestIDController(logger.Sugar(), scope, storageFty, tenants)
	projectIssuesController := controller.NewProjectIssuesController(logger.Sugar(), scope, storageFty, tenants)
	issueHistoryController := controller.NewListIssueHistoryController(logger.Sugar(), scope, storageFty, tenants)
	fixReportController := controller.NewRecordFixReportController(storageFty, tenants, registry)
	fixAttemptsController := controller.NewListFixAttemptsByRequestIDController(scope, storageFty, tenants)
	nearestGreenController := controller.NewNearestGreenChangeController(logger.Sugar(), scope, storageFty, sourceControl, tenants)
	srv := handler.NewStovepipeServer(
		pingController, ingestController, requestHistoryController, projectStatusController,
		listController, queueStatusController, openIssuesController,
		requestIssuesController, projectIssuesController, issueHistoryController, fixReportController, projectsController, brokenProjectsController, projectHistoryController,
		fixAttemptsController, nearestGreenController,
	)
	pb.RegisterStovepipeServer(grpcServer, srv)

	// Register reflection service for debugging with grpcurl
	reflection.Register(grpcServer)

	// Listen on configurable port
	port := os.Getenv("PORT")
	if port == "" {
		port = ":8083"
	}
	listener, err := net.Listen("tcp", port)
	if err != nil {
		return fmt.Errorf("failed to listen on port %s: %w", port, err)
	}

	fmt.Printf("Stovepipe gRPC server is running on %s\n", port)
	fmt.Println("Press Ctrl+C to stop, or send a SIGTERM.")

	// Start server in a goroutine and wait for it to finish
	serverErrCh := make(chan error, 1)
	go func() {
		serverErrCh <- grpcServer.Serve(listener)
	}()

	// Wait for interrupt signal or server critical error
	var serverErr error
	select {
	case <-ctx.Done():
		fmt.Println("Shutting down stovepipe server due to interruption signal...")

		// Set the error to the context cancellation error to be surfaced as a desired exit code by the main function
		// to indicate that the server was stopped as intended. It may be overridden by the server error if any.
		err = ctx.Err()

		// stop GRPC server and wait for it to exit
		grpcServer.GracefulStop()
		serverErr = <-serverErrCh
	case serverErr = <-serverErrCh:
		fmt.Println("Shutting down stovepipe server due to critical GRPC server error...")
		cancel()
	}

	if serverErr != nil {
		serverErr = fmt.Errorf("GRPC server exited with error: %w", serverErr)
	}

	// Stop consumers in reverse start order: primary first, then DLQ. The primary
	// pipeline writes the state that DLQ reconciliation reads, so draining primary
	// first means in-flight DLQ reconciliation finishes against a settled primary
	// rather than racing its shutdown.
	primaryStopErr := primaryConsumer.Stop(30000)
	dlqStopErr := dlqConsumer.Stop(30000)
	consumerStopErr := errors.Join(primaryStopErr, dlqStopErr)
	if consumerStopErr != nil {
		consumerStopErr = fmt.Errorf("failed to stop consumers: %w", consumerStopErr)
	}

	if consumerStopErr != nil || serverErr != nil {
		err = errors.Join(err, consumerStopErr, serverErr)
	}

	return err
}

func logEffectiveQueueConfigurations(ctx context.Context, logger *zap.Logger, configs queueconfigprovider.Store) {
	resolved, err := configs.List(ctx)
	if err != nil {
		logger.Warn("failed to list effective queue configurations", zap.Error(err))
		return
	}

	for _, cfg := range resolved {
		logger.Info("queue configuration loaded",
			zap.String("queue", cfg.Name),
			zap.Any("stages", cfg.Stages),
		)
	}
}

func seedPeriodicMetrics(ctx context.Context, registry consumer.TopicRegistry, tenants []string) error {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	topics := []consumer.TopicKey{
		stovepipemq.TopicKeyQueueHealthMetrics,
		stovepipemq.TopicKeyOpenIssueMetrics,
		stovepipemq.TopicKeySchedulingMetrics,
		stovepipemq.TopicKeyBrokenProjectMetrics,
	}

	for _, queue := range tenants {
		for _, key := range topics {
			if err := periodicmetrics.Schedule(ctx, registry, key, queue); err != nil {
				return fmt.Errorf("schedule %s for queue %q: %w", key, queue, err)
			}
		}
	}
	return nil
}

// registerPrimaryControllers creates the primary-pipeline queue controllers and
// registers them with c, returning how many were registered.
func registerPrimaryControllers(
	c consumer.Consumer,
	logger *zap.SugaredLogger,
	scope tally.Scope,
	store storage.Factory,
	configs queueconfigprovider.Store,
	registry consumer.TopicRegistry,
	sourceControl sourcecontrol.Factory,
	brf buildrunner.Factory,
	hooks hookext.Hooks,
	detectorFactory buildissue.DetectorFactory,
	repairExecutors fixer.Factory,
	executionGate consumergate.Gate,
) (int, error) {
	materializer := requestlog.NewMaterializer(scope, requestlog.WithHookPublishing(registry, hookevent.FixLifecycleEvent))
	var count int
	queueHealthController := periodicmetrics.NewController(
		logger, queuehealthmetrics.NewTask(scope, store, sourceControl),
		configs,
		func(stages queueconfig.Stages) queueconfig.MetricsConfig { return stages.QueueHealthMetrics },
		stovepipemq.TopicKeyQueueHealthMetrics, "stovepipe-queuehealthmetrics",
	)
	if err := c.Register(queueHealthController); err != nil {
		return count, fmt.Errorf("failed to register queue health metrics controller: %w", err)
	}
	count++

	openIssueController := periodicmetrics.NewController(
		logger, openissuemetrics.NewTask(scope, store),
		configs,
		func(stages queueconfig.Stages) queueconfig.MetricsConfig { return stages.OpenIssueMetrics },
		stovepipemq.TopicKeyOpenIssueMetrics, "stovepipe-openissuemetrics",
	)
	if err := c.Register(openIssueController); err != nil {
		return count, fmt.Errorf("failed to register open issue metrics controller: %w", err)
	}
	count++

	executionGroups := schedulingmetrics.ConsumerGroups{
		Process: "stovepipe-process",
		Build:   "stovepipe-build",
	}
	schedulingTask := schedulingmetrics.NewTask(
		scope,
		store,
		configs,
		sourceControl,
		brf,
		executionGate,
		executionGroups,
	)
	schedulingController := periodicmetrics.NewController(
		logger, schedulingTask,
		configs,
		func(stages queueconfig.Stages) queueconfig.MetricsConfig { return stages.SchedulingMetrics },
		stovepipemq.TopicKeySchedulingMetrics, "stovepipe-schedulingmetrics",
	)
	if err := c.Register(schedulingController); err != nil {
		return count, fmt.Errorf("failed to register scheduling metrics controller: %w", err)
	}
	count++

	brokenProjectController := periodicmetrics.NewController(
		logger, brokenprojectmetrics.NewTask(scope, store, configs),
		configs,
		func(stages queueconfig.Stages) queueconfig.MetricsConfig { return stages.BrokenProjectMetrics },
		stovepipemq.TopicKeyBrokenProjectMetrics, "stovepipe-brokenprojectmetrics",
	)
	if err := c.Register(brokenProjectController); err != nil {
		return count, fmt.Errorf("failed to register broken project metrics controller: %w", err)
	}
	count++

	processController := process.NewController(
		logger,
		scope,
		store,
		materializer,
		configs,
		sourceControl,
		registry,
		stovepipemq.TopicKeyProcess,
		executionGroups.Process,
	)
	if err := c.Register(processController); err != nil {
		return count, fmt.Errorf("failed to register process controller: %w", err)
	}
	count++

	buildController := build.NewController(logger, scope, store, materializer, brf, registry, stovepipemq.TopicKeyBuild, executionGroups.Build)
	if err := c.Register(buildController); err != nil {
		return count, fmt.Errorf("failed to register build controller: %w", err)
	}
	count++

	buildSignalController := buildsignal.NewController(
		logger,
		scope,
		store,
		configs,
		materializer,
		brf,
		registry,
		stovepipemq.TopicKeyBuildSignal,
		"stovepipe-buildsignal",
	)
	if err := c.Register(buildSignalController); err != nil {
		return count, fmt.Errorf("failed to register buildsignal controller: %w", err)
	}
	count++

	analysisController := buildanalysis.NewController(
		logger,
		scope,
		store,
		configs,
		materializer,
		detectorFactory,
		registry,
		stovepipemq.TopicKeyBuildAnalysis,
		"stovepipe-buildanalysis",
	)
	if err := c.Register(analysisController); err != nil {
		return count, fmt.Errorf("failed to register buildanalysis controller: %w", err)
	}
	count++

	issueTrackController := issuetrack.NewController(
		logger,
		scope,
		store,
		configs,
		materializer,
		registry,
		stovepipemq.TopicKeyIssueTrack,
		"stovepipe-issuetrack",
	)
	if err := c.Register(issueTrackController); err != nil {
		return count, fmt.Errorf("failed to register issuetrack controller: %w", err)
	}
	count++

	fixController := fix.NewController(logger, scope, store, materializer, repairExecutors, registry, stovepipemq.TopicKeyFix, "stovepipe-fix")
	if err := c.Register(fixController); err != nil {
		return count, fmt.Errorf("failed to register fix controller: %w", err)
	}
	count++

	if err := c.Register(fixtrack.NewController(store, repairExecutors, materializer, configs, "stovepipe-fixtrack")); err != nil {
		return count, fmt.Errorf("failed to register fix tracking controller: %w", err)
	}
	count++

	projectController := projectanalysis.NewController(logger, scope, store, materializer, projectstatusnoop.New(), projectissuesnoop.New(), noopReporterFactory{}, registry, stovepipemq.TopicKeyProjectAnalysis, "stovepipe-projectanalysis")
	if err := c.Register(projectController); err != nil {
		return count, fmt.Errorf("failed to register projectanalysis controller: %w", err)
	}
	count++

	projectTrackController := projecttrack.NewController(logger, scope, store, configs, stovepipemq.TopicKeyProjectTrack, "stovepipe-projecttrack")
	if err := c.Register(projectTrackController); err != nil {
		return count, fmt.Errorf("failed to register projecttrack controller: %w", err)
	}
	count++

	greenIndexController := greenprojectindex.NewController(scope, store, sourceControl, materializer, "stovepipe-greenprojectindex")
	if err := c.Register(greenIndexController); err != nil {
		return count, fmt.Errorf("failed to register green project index controller: %w", err)
	}
	count++

	recordController := record.NewController(logger, scope, store, materializer, sourceControl, registry, stovepipemq.TopicKeyRecord, "stovepipe-record")
	if err := c.Register(recordController); err != nil {
		return count, fmt.Errorf("failed to register record controller: %w", err)
	}
	count++

	hookController := platformhook.NewController(logger, scope, hooks, basehook.TopicKeyHook, "stovepipe-hook")
	if err := c.Register(hookController); err != nil {
		return count, fmt.Errorf("failed to register hook controller: %w", err)
	}
	count++

	return count, nil
}

// registerDLQControllers creates one DLQ reconciler per primary stage and
// registers them with c, returning how many were registered.
func registerDLQControllers(
	c consumer.Consumer,
	logger *zap.SugaredLogger,
	scope tally.Scope,
	store storage.Factory,
	registry consumer.TopicRegistry,
	repairExecutors fixer.Factory,
) (int, error) {
	// Workflow recovery repairs logs and projections without replaying their notifications.
	historyOnly := requestlog.NewMaterializer(scope)
	var count int

	processDLQController := dlq.NewDLQRequestController(logger, scope, store, historyOnly, dlq.TopicKey(stovepipemq.TopicKeyProcess), "stovepipe-process-dlq")
	if err := c.Register(processDLQController); err != nil {
		return count, fmt.Errorf("failed to register process dlq controller: %w", err)
	}
	count++

	buildDLQController := dlq.NewDLQBuildController(logger, scope, store, historyOnly, dlq.TopicKey(stovepipemq.TopicKeyBuild), "stovepipe-build-dlq")
	if err := c.Register(buildDLQController); err != nil {
		return count, fmt.Errorf("failed to register build dlq controller: %w", err)
	}
	count++

	buildSignalDLQController := dlq.NewDLQBuildSignalController(logger, scope, store, historyOnly, dlq.TopicKey(stovepipemq.TopicKeyBuildSignal), "stovepipe-buildsignal-dlq")
	if err := c.Register(buildSignalDLQController); err != nil {
		return count, fmt.Errorf("failed to register buildsignal dlq controller: %w", err)
	}
	count++

	analysisDLQController := buildanalysis.NewDLQController(logger, scope, store, historyOnly, dlq.TopicKey(stovepipemq.TopicKeyBuildAnalysis), "stovepipe-buildanalysis-dlq")
	if err := c.Register(analysisDLQController); err != nil {
		return count, fmt.Errorf("failed to register buildanalysis dlq controller: %w", err)
	}
	count++

	issueTrackDLQController := issuetrack.NewDLQController(logger, scope, store, historyOnly, dlq.TopicKey(stovepipemq.TopicKeyIssueTrack), "stovepipe-issuetrack-dlq")
	if err := c.Register(issueTrackDLQController); err != nil {
		return count, fmt.Errorf("failed to register issuetrack dlq controller: %w", err)
	}
	count++

	if err := c.Register(fixtrack.NewDLQController(logger, store, historyOnly, dlq.TopicKey(stovepipemq.TopicKeyFixTrack), "stovepipe-fixtrack-dlq")); err != nil {
		return count, fmt.Errorf("register fix tracking DLQ: %w", err)
	}
	count++

	fixDLQController := fix.NewDLQController(logger, scope, store, historyOnly, repairExecutors, dlq.TopicKey(stovepipemq.TopicKeyFix), "stovepipe-fix-dlq")
	if err := c.Register(fixDLQController); err != nil {
		return count, fmt.Errorf("failed to register fix dlq controller: %w", err)
	}
	count++

	projectDLQController := projectanalysis.NewDLQController(logger, scope, store, historyOnly, registry, dlq.TopicKey(stovepipemq.TopicKeyProjectAnalysis), "stovepipe-projectanalysis-dlq")
	if err := c.Register(projectDLQController); err != nil {
		return count, fmt.Errorf("failed to register projectanalysis dlq controller: %w", err)
	}
	count++

	projectTrackDLQController := projecttrack.NewDLQController(logger, scope, store, dlq.TopicKey(stovepipemq.TopicKeyProjectTrack), "stovepipe-projecttrack-dlq")
	if err := c.Register(projectTrackDLQController); err != nil {
		return count, fmt.Errorf("failed to register projecttrack dlq controller: %w", err)
	}
	count++

	recordDLQController := record.NewDLQController(logger, scope, store, historyOnly, registry, dlq.TopicKey(stovepipemq.TopicKeyRecord), "stovepipe-record-dlq")
	if err := c.Register(recordDLQController); err != nil {
		return count, fmt.Errorf("failed to register record dlq controller: %w", err)
	}
	count++

	hookDLQController := platformhook.NewDLQController(logger, scope, dlq.TopicKey(basehook.TopicKeyHook), "stovepipe-hook-dlq")
	if err := c.Register(hookDLQController); err != nil {
		return count, fmt.Errorf("failed to register hook dlq controller: %w", err)
	}
	count++

	return count, nil
}

// Hook topics are domain-qualified because several domains share the logical hook key.
func newTopicRegistry(q extqueue.Queue, subscriberName string) (consumer.TopicRegistry, error) {
	metricsSubscription := extqueue.SingleMessageSubscriptionConfig(subscriberName, "stovepipe-queuehealthmetrics")
	// The recurring task must survive crashes and failed postponements indefinitely.
	metricsSubscription.Retry.MaxAttempts = 0
	metricsSubscription.DLQ.Enabled = false

	openIssueSubscription := extqueue.SingleMessageSubscriptionConfig(
		subscriberName, "stovepipe-openissuemetrics",
	)
	openIssueSubscription.Retry.MaxAttempts = 0
	openIssueSubscription.DLQ.Enabled = false

	schedulingSubscription := extqueue.SingleMessageSubscriptionConfig(
		subscriberName, "stovepipe-schedulingmetrics",
	)
	schedulingSubscription.Retry.MaxAttempts = 0
	schedulingSubscription.DLQ.Enabled = false

	brokenProjectSubscription := extqueue.SingleMessageSubscriptionConfig(
		subscriberName, "stovepipe-brokenprojectmetrics",
	)
	brokenProjectSubscription.Retry.MaxAttempts = 0
	brokenProjectSubscription.DLQ.Enabled = false

	fixTrackingSubscription := extqueue.SingleMessageSubscriptionConfig(subscriberName, "stovepipe-fixtrack")
	// Read-model retries must not exhaust during a dependency outage. The
	// controller rejects malformed/unrecoverable messages instead of retrying them.
	greenIndexSubscription := extqueue.ExtendedSubscriptionConfig(subscriberName, "stovepipe-greenprojectindex")
	greenIndexSubscription.Retry.MaxAttempts = 0
	greenIndexSubscription.DLQ.Enabled = false
	return consumer.NewTopicRegistry([]consumer.TopicConfig{
		{
			Key:          stovepipemq.TopicKeyQueueHealthMetrics,
			Name:         "queuehealthmetrics",
			Queue:        q,
			Subscription: metricsSubscription,
		},
		{
			Key:          stovepipemq.TopicKeyOpenIssueMetrics,
			Name:         "openissuemetrics",
			Queue:        q,
			Subscription: openIssueSubscription,
		},
		{
			Key:          stovepipemq.TopicKeySchedulingMetrics,
			Name:         "schedulingmetrics",
			Queue:        q,
			Subscription: schedulingSubscription,
		},
		{
			Key:          stovepipemq.TopicKeyBrokenProjectMetrics,
			Name:         "brokenprojectmetrics",
			Queue:        q,
			Subscription: brokenProjectSubscription,
		},
		{
			Key:   stovepipemq.TopicKeyProcess,
			Name:  "process",
			Queue: q,
			Subscription: extqueue.DefaultSubscriptionConfig(
				subscriberName, "stovepipe-process",
			),
		},
		{
			Key:   stovepipemq.TopicKeyBuild,
			Name:  "build",
			Queue: q,
			Subscription: extqueue.DefaultSubscriptionConfig(
				subscriberName, "stovepipe-build",
			),
		},
		{
			Key:   stovepipemq.TopicKeyBuildSignal,
			Name:  "buildsignal",
			Queue: q,
			Subscription: extqueue.ExtendedSubscriptionConfig(
				subscriberName, "stovepipe-buildsignal",
			),
		},
		{Key: stovepipemq.TopicKeyGreenProjectIndex, Name: "greenprojectindex", Queue: q, Subscription: greenIndexSubscription},
		{Key: stovepipemq.TopicKeyProjectAnalysis, Name: "projectanalysis", Queue: q,
			Subscription: extqueue.ExtendedSubscriptionConfig(subscriberName, "stovepipe-projectanalysis")},
		{Key: dlq.TopicKey(stovepipemq.TopicKeyProjectAnalysis), Name: "projectanalysis_dlq", Queue: q,
			Subscription: extqueue.DLQSubscriptionConfig(subscriberName, "stovepipe-projectanalysis-dlq")},
		{
			Key:          stovepipemq.TopicKeyProjectTrack,
			Name:         "projecttrack",
			Queue:        q,
			Subscription: extqueue.SingleMessageSubscriptionConfig(subscriberName, "stovepipe-projecttrack"),
		},
		{
			Key:          dlq.TopicKey(stovepipemq.TopicKeyProjectTrack),
			Name:         "projecttrack_dlq",
			Queue:        q,
			Subscription: extqueue.DLQSubscriptionConfig(subscriberName, "stovepipe-projecttrack-dlq"),
		},
		{
			Key:   stovepipemq.TopicKeyRecord,
			Name:  "record",
			Queue: q,
			Subscription: extqueue.ExtendedSubscriptionConfig(
				subscriberName, "stovepipe-record",
			),
		},
		{
			Key:   basehook.TopicKeyHook,
			Name:  "stovepipe-hook",
			Queue: q,
			Subscription: extqueue.DefaultSubscriptionConfig(
				subscriberName, "stovepipe-hook",
			),
		},
		{
			Key:          dlq.TopicKey(stovepipemq.TopicKeyProcess),
			Name:         "process_dlq",
			Queue:        q,
			Subscription: extqueue.DLQSubscriptionConfig(subscriberName, "stovepipe-process-dlq"),
		},
		{
			Key:          dlq.TopicKey(stovepipemq.TopicKeyBuild),
			Name:         "build_dlq",
			Queue:        q,
			Subscription: extqueue.DLQSubscriptionConfig(subscriberName, "stovepipe-build-dlq"),
		},
		{
			Key:          dlq.TopicKey(stovepipemq.TopicKeyBuildSignal),
			Name:         "buildsignal_dlq",
			Queue:        q,
			Subscription: extqueue.DLQSubscriptionConfig(subscriberName, "stovepipe-buildsignal-dlq"),
		},
		{
			Key:          dlq.TopicKey(stovepipemq.TopicKeyRecord),
			Name:         "record_dlq",
			Queue:        q,
			Subscription: extqueue.DLQSubscriptionConfig(subscriberName, "stovepipe-record-dlq"),
		},
		{
			Key:          dlq.TopicKey(basehook.TopicKeyHook),
			Name:         "stovepipe-hook_dlq",
			Queue:        q,
			Subscription: extqueue.DLQSubscriptionConfig(subscriberName, "stovepipe-hook-dlq"),
		},
		{
			Key:          stovepipemq.TopicKeyIssueTrack,
			Name:         "issuetrack",
			Queue:        q,
			Subscription: extqueue.SingleMessageSubscriptionConfig(subscriberName, "stovepipe-issuetrack"),
		},
		{
			Key:          dlq.TopicKey(stovepipemq.TopicKeyIssueTrack),
			Name:         "issuetrack_dlq",
			Queue:        q,
			Subscription: extqueue.DLQSubscriptionConfig(subscriberName, "stovepipe-issuetrack-dlq"),
		},
		{Key: dlq.TopicKey(stovepipemq.TopicKeyFixTrack), Name: "fixtrack_dlq", Queue: q,
			Subscription: extqueue.DLQSubscriptionConfig(subscriberName, "stovepipe-fixtrack-dlq")},
		{
			Key:          stovepipemq.TopicKeyFixTrack,
			Name:         "fixtrack",
			Queue:        q,
			Subscription: fixTrackingSubscription,
		},
		{
			Key:          stovepipemq.TopicKeyFix,
			Name:         "fix",
			Queue:        q,
			Subscription: extqueue.ExtendedSubscriptionConfig(subscriberName, "stovepipe-fix"),
		},
		{
			Key:          dlq.TopicKey(stovepipemq.TopicKeyFix),
			Name:         "fix_dlq",
			Queue:        q,
			Subscription: extqueue.DLQSubscriptionConfig(subscriberName, "stovepipe-fix-dlq"),
		},
		{
			Key:          stovepipemq.TopicKeyBuildAnalysis,
			Name:         "buildanalysis",
			Queue:        q,
			Subscription: extqueue.ExtendedSubscriptionConfig(subscriberName, "stovepipe-buildanalysis"),
		},
		{
			Key:          dlq.TopicKey(stovepipemq.TopicKeyBuildAnalysis),
			Name:         "buildanalysis_dlq",
			Queue:        q,
			Subscription: extqueue.DLQSubscriptionConfig(subscriberName, "stovepipe-buildanalysis-dlq"),
		},
	})
}

// storageFactory adapts the MySQL storage backend's queue binding to the
// storage.Factory seam. Routing every queue to the single shared backend is
// this host's policy; a deployment that splits queues across backends swaps
// this adapter for a routing one.
type storageFactory struct {
	backend *storageMySQL.Storage
}

// For returns the queue-scoped store aggregate bound to the queue named in config.
func (f storageFactory) For(config storage.Config) (storage.Storage, error) {
	return f.backend.For(config.QueueName)
}

// counterFactory binds a queue to Stovepipe's MySQL backend.
type counterFactory struct {
	db    *sql.DB
	scope tally.Scope
}

// For returns the durable Counter bound to the queue named in config.
func (f counterFactory) For(config counter.Config) (counter.Counter, error) {
	if config.QueueName == "" {
		return nil, fmt.Errorf("queue name must not be empty")
	}
	return mysqlcounter.NewCounter(f.db, f.scope, config.QueueName), nil
}
