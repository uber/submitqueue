CREATE TABLE IF NOT EXISTS broken_project (
    queue                    VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin  NOT NULL,
    project                  VARBINARY(1020) NOT NULL,
    first_broken_request_id  VARBINARY(255)  NOT NULL,
    PRIMARY KEY (queue, project)
) ENGINE=InnoDB;
