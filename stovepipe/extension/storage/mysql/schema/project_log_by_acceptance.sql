-- Empty project keys identify requests with any project observations; nonempty keys select one project.
CREATE TABLE IF NOT EXISTS project_log_by_acceptance (
    queue           VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    project         VARBINARY(1020) NOT NULL,
    accepted_at_ms  BIGINT NOT NULL,
    request_id      VARBINARY(255) NOT NULL,
    PRIMARY KEY (queue, project, accepted_at_ms, request_id)
) ENGINE=InnoDB;
