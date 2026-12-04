-- HyperSync bytes received on the wire (gzip) per hour, by page kind: safe, finalized, backfill.
SELECT toStartOfHour(ts) AS time, kind, round(sum(wire_bytes) / 1e6, 2) AS mb
FROM fetch_stats
WHERE $__timeFilter(ts)
GROUP BY time, kind
ORDER BY time;
