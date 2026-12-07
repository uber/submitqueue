-- Retained, terminal gateway history in a queue isolated from live demo requests.
SET @history_now = CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3)) * 1000 AS SIGNED);
SET @history_logical = 'github://github.example.com/example/history/pull/124';
SET @history_old_uri = CONCAT(@history_logical, '/', REPEAT('a', 40));
SET @history_recent_uri = CONCAT(@history_logical, '/', REPEAT('b', 40));
SET @history_old_received_ms = @history_now - 72 * 60 * 60 * 1000;
SET @history_recent_received_ms = @history_now - 60 * 60 * 1000;

INSERT INTO request_summary (queue, request_id, change_uris, received_at_ms, status, request_version, status_timestamp_ms, version, last_error, metadata)
VALUES ('test-queue', '990001', JSON_ARRAY(@history_old_uri), @history_old_received_ms, 'landed', 1, @history_old_received_ms + 300000, 1, '', JSON_OBJECT()),
       ('test-queue', '990002', JSON_ARRAY(@history_recent_uri), @history_recent_received_ms, 'landed', 1, @history_recent_received_ms + 300000, 1, '', JSON_OBJECT());

INSERT INTO request_receipt (queue, received_at_ms, request_id)
SELECT queue, received_at_ms, request_id FROM request_summary WHERE queue = 'test-queue' AND request_id IN ('990001', '990002');

INSERT INTO change_uri_request_mapping (queue, change_uri, received_at_ms, request_id)
SELECT queue, JSON_UNQUOTE(JSON_EXTRACT(change_uris, '$[0]')), received_at_ms, request_id FROM request_summary WHERE queue = 'test-queue' AND request_id IN ('990001', '990002');

INSERT INTO request_log (queue, request_id, timestamp_ms, salt, type, status, event, request_version, last_error, metadata)
SELECT queue, request_id, status_timestamp_ms, 1, 'status', status, '', request_version, last_error, metadata FROM request_summary WHERE queue = 'test-queue' AND request_id IN ('990001', '990002');

INSERT INTO review_request (queue, review_uri, change_uri, received_at_ms, request_id)
SELECT queue, @history_logical, '', received_at_ms, request_id FROM request_summary WHERE queue = 'test-queue' AND request_id IN ('990001', '990002');

INSERT INTO review_request (queue, review_uri, change_uri, received_at_ms, request_id)
SELECT queue, @history_logical, JSON_UNQUOTE(JSON_EXTRACT(change_uris, '$[0]')), received_at_ms, request_id FROM request_summary WHERE queue = 'test-queue' AND request_id IN ('990001', '990002');
