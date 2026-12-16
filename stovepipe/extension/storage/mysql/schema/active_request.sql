-- Queue-local identities pending terminal observation, ordered by the primary key.
CREATE TABLE IF NOT EXISTS active_request (
    queue VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    request_id VARBINARY(255) NOT NULL,
    PRIMARY KEY (queue, request_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
