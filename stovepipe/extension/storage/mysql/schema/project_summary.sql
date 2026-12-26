CREATE TABLE IF NOT EXISTS project_summary (
    queue                    VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin  NOT NULL,
    project                  VARBINARY(1020) NOT NULL,
    degree                   DOUBLE          NOT NULL,
    request_id               VARBINARY(255)  NOT NULL,
    changed_at_ms            BIGINT          NOT NULL,
    first_broken_request_id  VARBINARY(255)  NOT NULL,
    broken_since_ms          BIGINT          NOT NULL,
    version                  INT             NOT NULL,
    PRIMARY KEY (queue, project)
) ENGINE=InnoDB;
