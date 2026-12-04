-- USDC transfers per 15 minutes of block time (FINAL: one row per transfer, deletions dropped).
SELECT toStartOfFifteenMinutes(block_time) AS time, count() AS transfers
FROM transfers FINAL
WHERE $__timeFilter(block_time) AND is_deleted = 0
GROUP BY time
ORDER BY time;
