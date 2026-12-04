CREATE TABLE IF NOT EXISTS fix_named_report (
    queue VARBINARY(255) NOT NULL,
    executor_id VARBINARY(128) NOT NULL,
    fix_id VARBINARY(255) NOT NULL,
    report_id VARBINARY(255) NOT NULL,
    payload_json MEDIUMBLOB NOT NULL,
    PRIMARY KEY (queue, executor_id, fix_id, report_id)
) ENGINE=InnoDB;
