-- Retained read-model fixtures have no receipt entries and cannot affect list tests.
INSERT INTO request_summary (queue, request_id, change_uris, received_at_ms, status, request_version, status_timestamp_ms, version, last_error, metadata) VALUES
('demo-queue', '90001', '[]', 1700000000000, 'error', 3, 1700000060000, 3, 'No viable build path remains.', '{"failure_category":"build_failed"}'),
('demo-queue', '90002', '[]', 1700000000000, 'error', 2, 1700000060000, 2, 'A change is already in flight.', '{"failure_category":"duplicate","duplicate_of":"90010"}'),
('demo-queue', '90003', '[]', 1700000000000, 'error', 3, 1700000060000, 3, 'The changes do not apply cleanly.', '{"failure_category":"merge_conflict","conflicting_files":"lib/one.go\\napp/two.go"}'),
('demo-queue', '90004', '[]', 1700000000000, 'error', 2, 1700000060000, 2, 'A required check rejected this request.', '{"failure_category":"validation_rejected"}'),
('demo-queue', '90005', '[]', 1700000000000, 'error', 3, 1700000060000, 3, 'Unclassified upstream error.', '{}'),
('demo-queue', '90006', '[]', 1700000000000, 'cancelled', 3, 1700000060000, 3, '', '{}'),
('demo-queue', '90007', '[]', 1700000000000, 'landed', 3, 1700000060000, 3, '', '{}'),
('demo-queue', '90010', '[]', 1700000000000, 'landed', 3, 1700000060000, 3, '', '{}');

INSERT INTO request_log (queue, request_id, timestamp_ms, salt, type, status, event, request_version, last_error, metadata) VALUES
('demo-queue', '90001', 1700000001000, 0, 'event', '', 'building', 0, '', '{"batch_id":"batch-1","path_id":"path-1","build_id":"build-1","attempt":"1","build_url":"https://ci.example/build/1"}'),
('demo-queue', '90001', 1700000002000, 0, 'event', '', 'built', 0, '', '{"batch_id":"batch-1","path_id":"path-1","build_id":"build-1","attempt":"1","build_url":"https://ci.example/build/1"}'),
('demo-queue', '90001', 1700000003000, 0, 'event', '', 'waiting', 0, '', '{"batch_id":"batch-1","path_id":"path-1"}'),
('demo-queue', '90001', 1700000004000, 0, 'event', '', 'invalidated', 0, '', '{"batch_id":"batch-1","path_id":"path-1"}'),
('demo-queue', '90001', 1700000005000, 0, 'event', '', 'building', 0, '', '{"batch_id":"batch-1","path_id":"path-2","build_id":"build-2","attempt":"2","build_url":"https://ci.example/build/2"}'),
('demo-queue', '90001', 1700000005500, 0, 'event', '', 'build_failed', 0, '', '{"batch_id":"batch-1","path_id":"path-2","build_id":"build-2","attempt":"2","build_url":"https://ci.example/build/2"}'),
('demo-queue', '90001', 1700000006000, 0, 'event', '', 'building', 0, '', '{"batch_id":"batch-1","path_id":"path-3","build_id":"build-3","attempt":"3","build_url":"javascript:alert(1)"}'),
('demo-queue', '90001', 1700000006500, 0, 'event', '', 'build_cancelled', 0, '', '{"batch_id":"batch-1","path_id":"path-3","build_id":"build-3","attempt":"3"}'),
('demo-queue', '90001', 1700000007000, 0, 'event', '', 'building', 0, '', '{"batch_id":"batch-1","path_id":"path-4","build_id":"build-4","attempt":"4"}'),
('demo-queue', '90001', 1700000060000, 0, 'status', 'error', '', 3, 'No viable build path remains.', '{"failure_category":"build_failed"}'),
('demo-queue', '90002', 1700000060000, 0, 'status', 'error', '', 2, 'A change is already in flight.', '{"failure_category":"duplicate","duplicate_of":"90010"}'),
('demo-queue', '90003', 1700000060000, 0, 'status', 'error', '', 3, 'The changes do not apply cleanly.', '{"failure_category":"merge_conflict","conflicting_files":"lib/one.go\\napp/two.go"}'),
('demo-queue', '90004', 1700000060000, 0, 'status', 'error', '', 2, 'A required check rejected this request.', '{"failure_category":"validation_rejected"}'),
('demo-queue', '90005', 1700000060000, 0, 'status', 'error', '', 3, 'Unclassified upstream error.', '{}'),
('demo-queue', '90006', 1700000001000, 0, 'status', 'cancelling', '', 0, '', '{"reason":"Superseded by a newer change"}'),
('demo-queue', '90006', 1700000060000, 0, 'status', 'cancelled', '', 3, '', '{}'),
('demo-queue', '90010', 1700000060000, 0, 'status', 'landed', '', 3, '', '{}');
