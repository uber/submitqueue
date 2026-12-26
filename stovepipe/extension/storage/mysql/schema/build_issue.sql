-- Durable observation identity with a versioned repair association; not an open-issue projection.
-- Build, task, and unit IDs use binary keys to preserve byte-exact identity.
CREATE TABLE IF NOT EXISTS build_issue (
    queue       VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    build_id    VARBINARY(1020) NOT NULL, -- Accommodates existing VARCHAR(255) utf8mb4 build IDs.

    task_id     VARBINARY(255) NOT NULL,
    unit_id     VARBINARY(1024) NOT NULL,

    fix_id      VARCHAR(255) NOT NULL DEFAULT '',
    version     INT NOT NULL DEFAULT 0,

    PRIMARY KEY (queue, build_id, task_id, unit_id)
) ENGINE=InnoDB;
