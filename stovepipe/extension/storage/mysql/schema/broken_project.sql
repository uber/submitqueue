CREATE TABLE IF NOT EXISTS broken_project (
    queue         VARBINARY(255) NOT NULL,
    request_order BIGINT NOT NULL,
    project       VARBINARY(1020) NOT NULL,
    PRIMARY KEY (queue, request_order, project)
) ENGINE=InnoDB;
