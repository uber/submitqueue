CREATE TABLE IF NOT EXISTS project_failure (
    queue          VARBINARY(255) NOT NULL,
    project        VARBINARY(1020) NOT NULL,
    request_order  BIGINT NOT NULL,
    uri            VARBINARY(1020) NOT NULL,
    observed_at_ms BIGINT NOT NULL,
    PRIMARY KEY (queue, project, request_order)
) ENGINE=InnoDB;
