-- Per-request repair milestones, projected from the immutable request log.
CREATE TABLE IF NOT EXISTS fix_summary (
    queue            VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    request_id       VARBINARY(255) NOT NULL,
    executor_id      VARBINARY(128) NOT NULL,
    fix_id           VARBINARY(255) NOT NULL,
    submitted_at_ms  BIGINT NOT NULL,
    dispatched_at_ms BIGINT NOT NULL,
    available_at_ms  BIGINT NOT NULL,
    change_url       TEXT NOT NULL,
    version          INT NOT NULL,
    PRIMARY KEY (queue, request_id, executor_id, fix_id)
) ENGINE=InnoDB;
