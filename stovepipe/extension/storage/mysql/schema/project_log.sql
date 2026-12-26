CREATE TABLE IF NOT EXISTS project_log (
    queue                    VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin  NOT NULL,
    project                  VARBINARY(1020) NOT NULL,
    request_id               BIGINT         NOT NULL,
    degree                   DOUBLE         NOT NULL,
    timestamp_ms             BIGINT         NOT NULL,
    state_source             VARBINARY(32)  NOT NULL,
    first_broken_request_id  VARBINARY(255) NOT NULL DEFAULT '',
    broken_since_ms          BIGINT         NOT NULL,
    PRIMARY KEY (queue, request_id, project)
) ENGINE=InnoDB;
