CREATE TABLE IF NOT EXISTS batch_dependent (
    queue VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    batch_id VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    dependents JSON NOT NULL,
    version INT NOT NULL,
    PRIMARY KEY (queue, batch_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
