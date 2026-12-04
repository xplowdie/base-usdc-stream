-- The ten largest transfers (mints and burns included) in the same 24 h as net_issuance_24h.
WITH (SELECT max(block_time) FROM transfers FINAL WHERE is_deleted = 0) AS t_end
SELECT block_time, block_number, kind, round(value / 1e6, 2) AS usdc, from_addr, to_addr, state,
       tx_hash
FROM transfers FINAL
WHERE is_deleted = 0 AND block_time > t_end - INTERVAL 24 HOUR AND block_time <= t_end
ORDER BY value DESC, block_number, log_index
LIMIT 10;
