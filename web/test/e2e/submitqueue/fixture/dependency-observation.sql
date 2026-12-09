-- Completed CI facts for a waiting path, not precomputed dependency evidence.
-- The test queues a real speculation delivery; only the worker publishes the observation.
SET @queue = 'e2e-respeculate-queue';
SET @now = CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3)) * 1000 AS UNSIGNED);
SET @changes = JSON_ARRAY('git://example.com/project/repository/refs/heads/change/1111111111111111111111111111111111111111');

INSERT INTO request (queue, id, change_uri, land_strategy, state, version) VALUES
    (@queue, '9000', @changes, 'squash_rebase', 'batched', 3),
    (@queue, '9001', @changes, 'squash_rebase', 'batched', 3);
INSERT INTO batch (queue, id, contains, dependencies, state, version) VALUES
    (@queue, '8000', JSON_ARRAY('9000'), JSON_ARRAY(), 'landing', 4),
    (@queue, '8001', JSON_ARRAY('9001'), JSON_ARRAY('8000'), 'speculating', 3);
INSERT INTO speculation_path_set (queue, head, paths, version) VALUES (
    @queue, '8001',
    JSON_ARRAY(JSON_OBJECT(
        'ID', SHA2(CONCAT('8001', CHAR(10), '8000=succeeds'), 256),
        'Path', JSON_OBJECT('Head', '8001', 'Dependencies', JSON_ARRAY(JSON_OBJECT('Batch', '8000', 'Assumption', 'succeeds'))),
        'Status', 'passed', 'Attempt', 1, 'Version', 1, 'CreatedAtMs', @now, 'UpdatedAtMs', @now
    ),JSON_OBJECT(
        'ID', SHA2(CONCAT('8001', CHAR(10), '8000=fails'), 256),
        'Path', JSON_OBJECT('Head', '8001', 'Dependencies', JSON_ARRAY(JSON_OBJECT('Batch', '8000', 'Assumption', 'fails'))),
        'Status', 'failed', 'Attempt', 1, 'Version', 1, 'CreatedAtMs', @now, 'UpdatedAtMs', @now
    )), 3
);
INSERT INTO request_summary (
    queue, request_id, change_uris, received_at_ms, status, request_version,
    status_timestamp_ms, version, last_error, metadata
) VALUES
    (@queue, '9000', @changes, @now - 1000, 'landing', 1, @now, 1, '', JSON_OBJECT('batch_id', '8000')),
    (@queue, '9001', @changes, @now, 'speculating', 1, @now, 1, '', JSON_OBJECT('batch_id', '8001', 'batch_version', '3'));
INSERT INTO request_receipt (queue, received_at_ms, request_id) VALUES
    (@queue, @now - 1000, '9000'), (@queue, @now, '9001');
INSERT INTO request_log (
    queue, request_id, timestamp_ms, salt, type, status, event, request_version, last_error, metadata
) VALUES
    (@queue, '9000', @now, 0, 'status', 'landing', '', 1, '', JSON_OBJECT('batch_id', '8000')),
    (@queue, '9001', @now, 0, 'status', 'speculating', '', 1, '', JSON_OBJECT('batch_id', '8001', 'batch_version', '3'));

INSERT INTO queue_batch_state (queue, state, batch_id) VALUES
    (@queue, 'landing', '8000'), (@queue, 'speculating', '8001');

INSERT INTO request_batch (queue, request_id, batch_id, version) VALUES
    (@queue, '9000', '8000', 1), (@queue, '9001', '8001', 1);
