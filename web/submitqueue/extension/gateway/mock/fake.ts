import type { GatewayHistoryEvent, GatewayQueueStatusReader, GatewayRequestDependencies, GatewayRequestSummary, SubmitQueueGateway } from "../gateway.js";

const DEFAULT_TIMESTAMP = 1_700_000_000_000n;
const DEFAULT_WINDOW_MS = 86_400_000n;

export function gatewayRequestFixture(
  overrides: Partial<GatewayRequestSummary> = {},
): GatewayRequestSummary {
  return {
    sqid: "demo-queue/1",
    queue: "demo-queue",
    changeUris: ["github://github.com/uber/submitqueue/pull/1/0123456789012345678901234567890123456789"],
    receivedAtMs: DEFAULT_TIMESTAMP,
    updatedAtMs: DEFAULT_TIMESTAMP,
    status: "speculating",
    lastError: "",
    metadata: {},
    ...overrides,
  };
}

export function gatewayHistoryFixture(
  overrides: Partial<GatewayHistoryEvent> = {},
): GatewayHistoryEvent {
  return {
    timestampMs: DEFAULT_TIMESTAMP,
    status: "started",
    lastError: "",
    metadata: {},
    type: "status",
    event: "",
    ...overrides,
  };
}

export function gatewayDependenciesFixture(overrides: Partial<GatewayRequestDependencies> = {}): GatewayRequestDependencies {
  return {
    queue: "demo-queue", sqid: "demo-queue/1", batchId: "head", state: "waiting",
    observedAtMs: DEFAULT_TIMESTAMP, pathId: "tested-path",
    dependencies: [{ sqid: "demo-queue/2", batchId: "dependency", batchState: "landing" }],
    ...overrides,
  };
}

export interface FakeGatewayReaderOptions {
  queues?: readonly { name: string }[];
  queuesError?: unknown;
  requests?: readonly GatewayRequestSummary[];
  nextPageToken?: string;
  /** Window reported for a continuation, which sends no bounds; a first page echoes its own bounds. */
  window?: { fromMs: bigint; toMs: bigint };
  summary?: GatewayRequestSummary;
  history?: readonly GatewayHistoryEvent[];
  listError?: unknown;
  summaryError?: unknown;
  historyError?: unknown;
  changeRequests?: readonly GatewayRequestSummary[];
  changeError?: unknown;
  queueStatus?: Awaited<ReturnType<NonNullable<GatewayQueueStatusReader["getQueueStatus"]>>>;
  queueStatusError?: unknown;
  dependencies?: GatewayRequestDependencies;
  dependenciesError?: unknown;
}

export function createFakeGatewayReader(options: FakeGatewayReaderOptions = {}): SubmitQueueGateway {
  const summary = options.summary ?? options.requests?.[0] ?? gatewayRequestFixture();
  return {
    ...(options.queueStatus === undefined && options.queueStatusError === undefined ? {} : {
      async getQueueStatus(input: { queue: string }) {
        if (options.queueStatusError !== undefined) {
          throw options.queueStatusError;
        }
        return options.queueStatus ?? {
          queue: input.queue, rejectLands: false, freezeProcessing: false, observedAtMs: DEFAULT_TIMESTAMP,
        };
      },
    }),
    ...(options.dependencies !== undefined || options.dependenciesError !== undefined ? {
      async getRequestDependencies() {
        if (options.dependenciesError !== undefined) throw options.dependenciesError;
        if (options.dependencies === undefined) throw new Error("Dependency fixture is not configured");
        return options.dependencies;
      },
    } : {}),
    async listQueues() {
      if (options.queuesError !== undefined) {
        throw options.queuesError;
      }
      return { queues: options.queues ?? [{ name: "demo-queue" }] };
    },
    async list(input) {
      if (options.listError !== undefined) {
        throw options.listError;
      }
      const window = options.window ?? { fromMs: DEFAULT_TIMESTAMP - DEFAULT_WINDOW_MS, toMs: DEFAULT_TIMESTAMP };
      return {
        requests: options.requests ?? [summary],
        nextPageToken: options.nextPageToken ?? "",
        receivedAtOrAfterMs: input.receivedLowerBound?.value ?? window.fromMs,
        receivedBeforeMs: input.receivedUpperBound?.value ?? window.toMs,
      };
    },
    async getRequestSummaryByID() {
      if (options.summaryError !== undefined) {
        throw options.summaryError;
      }
      return { request: summary };
    },
    async getRequestHistoryByID() {
      if (options.historyError !== undefined) {
        throw options.historyError;
      }
      return { events: options.history ?? [gatewayHistoryFixture()] };
    },
    async getRequestSummaryByChangeURI() {
      if (options.changeError !== undefined) {
        throw options.changeError;
      }
      return { requests: options.changeRequests ?? options.requests ?? [summary] };
    },
  };
}
