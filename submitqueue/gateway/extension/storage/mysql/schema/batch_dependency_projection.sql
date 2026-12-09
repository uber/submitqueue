-- Retained causal floors outlive presentation freshness. No TTL or secondary lookup.
CREATE TABLE IF NOT EXISTS batch_dependency_projection (
    queue VARCHAR(255) NOT NULL,
    batch_id VARCHAR(255) NOT NULL,
    snapshot JSON NOT NULL,
    version INT NOT NULL,
    PRIMARY KEY (queue, batch_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
