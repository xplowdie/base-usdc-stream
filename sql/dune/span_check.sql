-- The 2026-12-04 span (65840271, 66004994] on Dune, an index built without HyperSync or our RPC.
-- DuneSQL; runs on a Dune plan that can execute queries. Compare with docs/FACTS.md:
-- transfer counts, mints and burns, mints - burns, and in - out of the busiest addresses.
with t as (
  select evt_block_number as b, "from" as f, "to" as t, cast(value as decimal(38, 0)) as v
  from erc20_base.evt_transfer
  where contract_address = 0x833589fcd6edb6e08f4c7c32d4f71b54bda02913  -- USDC on Base
    and evt_block_date = date '2026-12-04'
    and evt_block_number between 65840272 and 66004994
),
totals as (
  select 'totals' as kind, cast(null as varchar) as address,
    count(*) as n, count_if(b < 66000272) as n_backfill, count_if(b >= 66000272) as n_live,
    count_if(f = 0x0000000000000000000000000000000000000000 and b < 66000272) as mints_backfill,
    count_if(t = 0x0000000000000000000000000000000000000000 and b < 66000272) as burns_backfill,
    sum(case when f = 0x0000000000000000000000000000000000000000 then v else 0 end)
      - sum(case when t = 0x0000000000000000000000000000000000000000 then v else 0 end) as net_raw,
    cast(null as decimal(38, 0)) as volume_raw
  from t
),
addr as (
  select a, sum(i) as i, sum(o) as o
  from (select t as a, v as i, cast(0 as decimal(38, 0)) as o from t
        union all
        select f as a, cast(0 as decimal(38, 0)) as i, v as o from t)
  where a <> 0x0000000000000000000000000000000000000000
  group by 1
),
top as (
  select 'top_address' as kind, cast(a as varchar) as address, cast(null as bigint) as n, cast(null as bigint) as n_backfill,
    cast(null as bigint) as n_live, cast(null as bigint) as mints_backfill, cast(null as bigint) as burns_backfill,
    i - o as net_raw, i + o as volume_raw
  from addr order by i + o desc limit 8
)
select * from totals
union all
select * from top
