-- Net USDC issuance over the 24 h that end at the newest block held, not at now(): a stopped
-- flow still reports its last day. A mint comes from the zero address, a burn goes to it.
-- data_from is the first block held in the window: before a day of history is backfilled the
-- sums cover less than 24 h. Raw units have 6 decimals; net_raw is signed (more can be burned).
WITH (SELECT max(block_time) FROM transfers FINAL WHERE is_deleted = 0) AS t_end
SELECT
    t_end - INTERVAL 24 HOUR AS from_time,
    t_end AS to_time,
    min(block_time) AS data_from,
    countIf(kind = 'mint') AS mints,
    countIf(kind = 'burn') AS burns,
    sumIf(value, kind = 'mint') AS minted_raw,
    sumIf(value, kind = 'burn') AS burned_raw,
    toInt256(minted_raw) - toInt256(burned_raw) AS net_raw,
    round(net_raw / 1e6, 2) AS net_usdc,
    countIf(state = 'safe') AS not_final_yet
FROM transfers FINAL
WHERE is_deleted = 0 AND block_time > t_end - INTERVAL 24 HOUR AND block_time <= t_end;
