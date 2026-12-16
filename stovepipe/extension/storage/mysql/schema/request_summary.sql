-- request_summary is the request-ID-keyed materialized view used by public status reads. The
-- request version identifies the winning lifecycle state; version guards concurrent projection
-- writers. queue leads the primary key so the table remains shardable by queue.
CREATE TABLE IF NOT EXISTS request_summary (
    queue                           VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    request_id                      VARCHAR(255) NOT NULL,
    uri                             VARCHAR(255) NOT NULL,
    base_uri                        VARCHAR(255) NOT NULL,
    state                           VARCHAR(64)  NOT NULL,
    request_version                 INT          NOT NULL,
    state_timestamp_ms              BIGINT       NOT NULL,
    version                         INT          NOT NULL,
    accepted_at_ms                  BIGINT       NOT NULL DEFAULT 0,
    outcome_reason                  VARCHAR(64)  NOT NULL DEFAULT '',
    project_results_completed_at_ms BIGINT       NOT NULL DEFAULT 0,
    project_count                   INT          NOT NULL DEFAULT 0,
    broken_project_count            INT          NOT NULL DEFAULT 0,
    project_analysis_enabled        BOOLEAN      NULL,
    PRIMARY KEY (queue, request_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
