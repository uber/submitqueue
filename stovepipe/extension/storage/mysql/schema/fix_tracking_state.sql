CREATE TABLE IF NOT EXISTS fix_tracking_state (
    queue VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    executor_id VARBINARY(128) NOT NULL,
    fix_id VARBINARY(255) NOT NULL,
    tracking_state JSON NULL,
    tracking_version INT NOT NULL DEFAULT 0,
    PRIMARY KEY (queue, executor_id, fix_id)
) ENGINE=InnoDB;
