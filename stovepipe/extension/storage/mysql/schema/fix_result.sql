CREATE TABLE IF NOT EXISTS fix_result (
    queue VARBINARY(255) NOT NULL,
    executor_id VARBINARY(128) NOT NULL,
    fix_id VARBINARY(255) NOT NULL,
    result_json MEDIUMBLOB NOT NULL,
    reconciliation JSON NULL,
    reconcile_version INT NOT NULL DEFAULT 0,
    PRIMARY KEY (queue, executor_id, fix_id)
) ENGINE=InnoDB;
