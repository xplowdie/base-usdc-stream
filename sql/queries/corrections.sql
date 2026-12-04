-- Corrections from the event log: transfers deleted by a reorg and blocks marked orphaned.
-- A message sent twice counts once.
SELECT
    uniqExactIf((block_number, log_index, block_hash), kind = 'transfer') AS deleted_transfers,
    uniqExactIf((block_number, block_hash), kind = 'block') AS orphaned_blocks,
    uniqExact(block_number) AS blocks_touched,
    if(count() = 0, NULL, max(inserted_at)) AS last_at
FROM events
WHERE (kind = 'transfer' AND state = 'deleted') OR (kind = 'block' AND state = 'orphaned');
