-- Request-history destinations for a fix, independent of callback arrival.
CREATE TABLE IF NOT EXISTS fix_request (
    queue VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    executor_id VARBINARY(128) NOT NULL,
    fix_id VARBINARY(255) NOT NULL,
    request_id VARBINARY(255) NOT NULL,
    PRIMARY KEY (queue, executor_id, fix_id, request_id)
) ENGINE=InnoDB;
