CREATE TABLE IF NOT EXISTS project_tracking (
    queue            VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin  NOT NULL,
    request_id       VARBINARY(255)  NOT NULL,
    cursor_project   VARBINARY(1020) NOT NULL,
    phase            VARBINARY(32)   NOT NULL,
    version          INT             NOT NULL,
    PRIMARY KEY (queue)
) ENGINE=InnoDB;
