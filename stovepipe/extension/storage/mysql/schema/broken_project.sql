CREATE TABLE IF NOT EXISTS broken_project (
    queue                    VARBINARY(255)  NOT NULL,
    project                  VARBINARY(1020) NOT NULL,
    first_broken_request_id  VARBINARY(255)  NOT NULL,
    PRIMARY KEY (queue, project)
) ENGINE=InnoDB;
