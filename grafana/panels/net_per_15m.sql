-- Net USDC issuance (mints - burns) per 15 minutes of block time, in USDC.
SELECT toStartOfFifteenMinutes(block_time) AS time,
       (toInt256(sumIf(value, kind = 'mint')) - toInt256(sumIf(value, kind = 'burn'))) / 1e6
           AS net_usdc
FROM transfers FINAL
WHERE $__timeFilter(block_time) AND is_deleted = 0
GROUP BY time
ORDER BY time;
