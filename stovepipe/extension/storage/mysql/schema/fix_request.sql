-- Independent of callback arrival: acceptance may be durable before a fix_report exists.
CREATE TABLE IF NOT EXISTS fix_request (
    queue VARBINARY(255) NOT NULL,
    executor_id VARBINARY(128) NOT NULL,
    fix_id VARBINARY(255) NOT NULL,
    request_id VARBINARY(255) NOT NULL,
    PRIMARY KEY (queue, executor_id, fix_id, request_id)
) ENGINE=InnoDB;
