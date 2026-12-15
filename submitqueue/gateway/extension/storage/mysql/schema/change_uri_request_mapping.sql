-- Typed raw-URI memberships, with binary identity and receipt ordering within each key.
-- lookup_key is appended to the legacy column order after retiring change_uri.
CREATE TABLE IF NOT EXISTS change_uri_request_mapping (
    queue VARBINARY(255) NOT NULL,
    received_at_ms BIGINT NOT NULL,
    request_id VARBINARY(255) NOT NULL,
    lookup_key VARBINARY(257) NOT NULL,
    PRIMARY KEY (queue, lookup_key, received_at_ms, request_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
