-- Byte-exact logical-change and pinned-version keyspaces, scoped to one queue.
CREATE TABLE IF NOT EXISTS change_request (
    queue VARBINARY(255) NOT NULL,
    change_uri VARBINARY(255) NOT NULL,
    change_version VARBINARY(40) NOT NULL,
    received_at_ms BIGINT NOT NULL,
    request_id VARBINARY(255) NOT NULL,
    PRIMARY KEY (queue, change_uri, change_version, received_at_ms, request_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
