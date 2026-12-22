-- One row per submitted change and request. The review prefix groups pinned changes;
-- an exact change prefix keeps receipt ordering. All URI comparisons are binary.
CREATE TABLE IF NOT EXISTS change_uri_request_mapping (
    queue VARBINARY(255) NOT NULL,
    change_uri VARBINARY(255) NOT NULL,
    received_at_ms BIGINT NOT NULL,
    request_id VARBINARY(255) NOT NULL,
    review_uri VARBINARY(255) NOT NULL,
    PRIMARY KEY (queue, review_uri, change_uri, received_at_ms, request_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
