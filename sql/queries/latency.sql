-- Block -> ClickHouse latency per state, for the live flow only: the backfill reads history days
-- after the fact, so blocks below live_start would only measure its age.
--   p50_s, p95_s, max_s: block time -> row in ClickHouse (waiting for safe or finalized,
--                        HyperSync, Kafka, the consumer);
--   kafka_*:             ingester sends -> row in ClickHouse (Kafka and the consumer only).
-- events has no block time, so it joins the row in transfers; a message sent twice counts once.
WITH (SELECT block FROM watermark FINAL WHERE name = 'live_start') AS live_start
SELECT
    state,
    count() AS rows,
    round(quantileExact(0.5)(total_ms) / 1000, 1) AS p50_s,
    round(quantileExact(0.95)(total_ms) / 1000, 1) AS p95_s,
    round(max(total_ms) / 1000, 1) AS max_s,
    round(quantileExact(0.5)(kafka_ms) / 1000, 2) AS kafka_p50_s,
    round(quantileExact(0.95)(kafka_ms) / 1000, 2) AS kafka_p95_s
FROM
(
    SELECT
        e.state AS state,
        toUnixTimestamp64Milli(e.first_in) - toInt64(toUnixTimestamp(t.block_time)) * 1000 AS total_ms,
        toUnixTimestamp64Milli(e.first_in) - toUnixTimestamp64Milli(e.first_sent) AS kafka_ms
    FROM
    (
        SELECT state, block_number, log_index,
               min(inserted_at) AS first_in, min(observed_at) AS first_sent
        FROM events
        WHERE kind = 'transfer' AND state IN ('safe', 'finalized') AND block_number >= live_start
        GROUP BY state, block_number, log_index
    ) AS e
    INNER JOIN
    (
        SELECT block_number, log_index, block_time
        FROM transfers FINAL
        WHERE block_number >= live_start AND is_deleted = 0
    ) AS t USING (block_number, log_index)
)
GROUP BY state
ORDER BY state DESC;
