-- Immutable lookup keys for acceptance-time listing; lifecycle state stays in request_summary.
-- Numeric request IDs break ties in acceptance timestamps by ingest ordinal.
CREATE TABLE IF NOT EXISTS request_acceptance (
    queue          VARCHAR(255)   NOT NULL,
    accepted_at_ms BIGINT         NOT NULL,
    request_id     BIGINT NOT NULL,
    PRIMARY KEY (queue, accepted_at_ms, request_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
