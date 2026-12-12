-- Byte-exact review and exact-change keyspaces, scoped to one queue.
CREATE TABLE IF NOT EXISTS review_request (
    queue VARBINARY(255) NOT NULL,
    review_uri VARBINARY(255) NOT NULL,
    change_uri VARBINARY(255) NOT NULL,
    received_at_ms BIGINT NOT NULL,
    request_id VARBINARY(255) NOT NULL,
    PRIMARY KEY (queue, review_uri, change_uri, received_at_ms, request_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
