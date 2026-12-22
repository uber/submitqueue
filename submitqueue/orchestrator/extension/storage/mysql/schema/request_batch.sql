CREATE TABLE IF NOT EXISTS request_batch (
    queue VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    request_id VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    batch_id VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    version INT NOT NULL,
    PRIMARY KEY (queue, request_id, batch_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
