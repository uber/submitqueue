CREATE TABLE IF NOT EXISTS fix_report (
    queue VARBINARY(255) NOT NULL,
    executor_id VARBINARY(128) NOT NULL,
    fix_id VARBINARY(255) NOT NULL,
    payload_json MEDIUMBLOB NOT NULL,
    tracking_state JSON NULL,
    tracking_version INT NOT NULL DEFAULT 0,
    PRIMARY KEY (queue, executor_id, fix_id)
) ENGINE=InnoDB;
