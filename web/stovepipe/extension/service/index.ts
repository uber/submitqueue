export interface RequestSummary {
  requestId: string;
  queue: string;
  changeUri: string;
  baseUri: string;
  requestState: string;
  stateUpdatedAtMs: bigint;
  acceptedAtMs: bigint;
  outcomeReason: string;
  projectCount: number;
  brokenProjectCount: number;
  projectAnalysisDecision: number;
}

export interface HistoryEvent {
  eventId: string;
  timestampMs: bigint;
  occurrence:
    | { case: "requestState" | "event"; value: string }
    | { case: undefined; value?: undefined };
  outcomeReason: string;
  data?: {
    payload:
      | { case: "requestState" | "buildTriggered" | "buildFinished" | "buildAnalysisAbandoned" | "issueTrackingAbandoned"; value: { buildId: string } }
      | { case: "validationFactRecorded"; value: { factDegree: number } }
      | { case: "projectFactsRecorded"; value: { projectFactCount: bigint; brokenProjectFactCount: bigint } }
      | { case: "greenProjectIndexFinished"; value: { outcome: string; lineage: string; coveredProjectCount: bigint } }
      | { case: "buildAnalysisCompleted"; value: { buildId: string; issueCount: bigint } }
      | { case: "issuesReconciled"; value: { buildId: string; closureMode: string } }
      | { case: "fixDispatched"; value: { executorId: string; fixId: string } }
      | { case: "fixAvailable"; value: { executorId: string; fixId: string; changeUrl: string; reused: boolean } }
      | { case: "fixSubmitted" | "fixSubmissionSkipped" | "fixSubmissionAbandoned"; value: {
          buildId: string; taskId: string; unitId: string; executorId: string; fixId: string; reason: string;
        } }
      | { case: undefined; value?: undefined };
  } | undefined;
}

export interface ProjectStatus {
  queue: string;
  requestId: string;
  requestState: string;
  updatedAtMs: bigint;
  repositoryResult:
    | { case: "repositoryBreakageDegree"; value: number }
    | { case: undefined; value?: undefined };
  projectResultsComplete: boolean;
  projects: {
    project: string;
    projectType: string;
    result:
      | { case: "breakageDegree"; value: number }
      | { case: undefined; value?: undefined };
  }[];
  nextPageToken: string;
}

export interface OpenIssueSummary {
  taskId: string;
  unitId: string;
  requestId: string;
  changedAtMs: bigint;
}

export interface BrokenProjectSummary {
  project: string;
  requestId: string;
  firstBrokenRequestId: string;
  brokenSinceMs: bigint;
}

export interface RequestIssueSummary {
  taskId: string;
  unitId: string;
  kind: string;
  buildId: string;
  firstSeenBuildId: string;
}

export interface ProjectIssueAttribution {
  taskId: string;
  unitId: string;
  project: string;
}

export interface ProjectIssuePage {
  attributions: ProjectIssueAttribution[];
  attributionComplete: boolean;
  nextPageToken: string;
}

/** Hosts supply a transport client; the library has no generated-binding dependency. */
export interface StovepipeService {
  listProjects(
    request: { queue: string; pageSize: number; pageToken: string },
    options?: { signal?: AbortSignal },
  ): Promise<{ projects: { project: string; degree: number; requestId: string }[]; nextPageToken: string }>;
  listBrokenProjects(
    request: { queue: string; pageSize: number; pageToken: string },
    options?: { signal?: AbortSignal },
  ): Promise<{ projects: BrokenProjectSummary[]; nextPageToken: string }>;
  listProjectHistory(
    request: { queue: string; project: string; pageSize: number; pageToken: string },
    options?: { signal?: AbortSignal },
  ): Promise<{
    entries: {
      project: string;
      requestId: string;
      degree: number;
      timestampMs: bigint;
      stateSource: string;
    }[];
    nextPageToken: string;
  }>;
  listIssueHistory(
    request: { queue: string; taskId: string; unitId: string; pageSize: number; pageToken: string },
    options?: { signal?: AbortSignal },
  ): Promise<{
    events: {
      taskId: string;
      unitId: string;
      event: string;
      buildId: string;
      timestampMs: bigint;
      firstSeenBuildId: string;
      requestId: string;
    }[];
    nextPageToken: string;
  }>;
  listRequestIssuesByProject(
    request: { queue: string; requestId: string; project: string; pageSize: number; pageToken: string },
    options?: { signal?: AbortSignal },
  ): Promise<ProjectIssuePage>;
  listRequestProjectsByIssue(
    request: { queue: string; requestId: string; taskId: string; unitId: string; pageSize: number; pageToken: string },
    options?: { signal?: AbortSignal },
  ): Promise<ProjectIssuePage>;
  getIssuesByRequestID(
    request: { queue: string; requestId: string; pageSize: number; pageToken: string },
    options?: { signal?: AbortSignal },
  ): Promise<{ issues: RequestIssueSummary[]; status: string; nextPageToken: string }>;
  listFixAttemptsByRequestID(
    request: { queue: string; requestId: string; pageSize: number; pageToken: string },
    options?: { signal?: AbortSignal },
  ): Promise<{
    fixAttempts: {
      executorId: string;
      fixId: string;
      submission: { case: "submittedAtMs"; value: bigint } | { case: undefined; value?: undefined };
      reportRecording: { case: "reportRecordedAtMs"; value: bigint } | { case: undefined; value?: undefined };
      availability: { case: "availableAtMs"; value: bigint } | { case: undefined; value?: undefined };
      changeUrl: string;
    }[];
    nextPageToken: string;
  }>;
  listOpenIssues(
    request: { queue: string; pageSize: number; pageToken: string },
    options?: { signal?: AbortSignal },
  ): Promise<{ issues: OpenIssueSummary[]; nextPageToken: string }>;
  list(
    request: { queue: string; pageSize: number; pageToken: string },
    options?: { signal?: AbortSignal },
  ): Promise<{ requests: RequestSummary[]; nextPageToken: string }>;
  getRequestHistoryByID(
    request: { queue: string; requestId: string },
    options?: { signal?: AbortSignal },
  ): Promise<{
    requestSummary?: RequestSummary | undefined;
    events: HistoryEvent[];
  }>;
  getProjectStatusByID(
    request: {
      queue: string;
      requestId: string;
      projects: string[];
      pageSize: number;
      pageToken: string;
    },
    options?: { signal?: AbortSignal },
  ): Promise<ProjectStatus>;
}
