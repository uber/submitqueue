-- Empty task/unit keys identify requests with any issue updates; nonempty tasks select an exact issue.
CREATE TABLE IF NOT EXISTS issue_log_by_acceptance (
    queue           VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    task_id         VARBINARY(255) NOT NULL,
    unit_id         VARBINARY(1024) NOT NULL,
    accepted_at_ms  BIGINT NOT NULL,
    request_id      VARBINARY(255) NOT NULL,
    PRIMARY KEY (queue, task_id, unit_id, accepted_at_ms, request_id)
) ENGINE=InnoDB;
