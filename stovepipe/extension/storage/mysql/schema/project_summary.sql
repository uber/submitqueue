CREATE TABLE IF NOT EXISTS project_summary (
    queue                    VARBINARY(255)  NOT NULL,
    project                  VARBINARY(1020) NOT NULL,
    degree                   DOUBLE          NOT NULL,
    request_id               VARBINARY(255)  NOT NULL,
    observed_at_ms           BIGINT          NOT NULL,
    first_broken_request_id  VARBINARY(255)  NOT NULL,
    broken_since_ms          BIGINT          NOT NULL,
    last_green_request_id    VARBINARY(255) NOT NULL DEFAULT '',
    version                  INT             NOT NULL,
    PRIMARY KEY (queue, project)
) ENGINE=InnoDB;
