{{ config(enabled=target.name == 'replay' and var('check_replay', false)) }}

-- Each scalar count checks that the fixture row exists exactly once.
with checks as (
    select 'wind forecast' as check_name, count(*) as matches
    from {{ ref('generation_forecast_error') }}
    where bidding_zone = 'SE3' and series = 'B19'
      and event_start_utc = timestamp '2025-10-26 01:00:00'
      and forecast_mw = 234 and actual_mw = 228 and error_mw = -6 and not ordering_conflict
    union all
    select 'late settlement', count(*) from {{ ref('imbalance') }}
    where bidding_zone = 'SE3' and metric = 'imbalance_price' and series = 'A04'
      and event_start_utc = timestamp '2025-10-26 01:00:00'
      and revision_type = 'FINAL_SETTLEMENT' and source_revision = 2
      and value = 63.82 and unit = 'EUR/MWh' and not ordering_conflict
    union all
    select 'price separation', count(*) from {{ ref('border_congestion') }}
    where origin = 'SE3' and destination = 'SE4'
      and event_start_utc = timestamp '2025-10-26 01:00:00'
      and flow_mw = 326 and origin_eur_mwh = 52.4 and destination_eur_mwh = 59.4
      and spread_eur_mwh = 7 and not ambiguous_input
)
select * from checks where matches <> 1
