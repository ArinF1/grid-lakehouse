with flows as (
    select bidding_zone as origin, split(series, '>')[1] as destination,
           event_start_utc, event_end_utc, case when unit = 'MW' then value end as flow_mw,
           candidates > 1 as flow_conflict
    from {{ ref('market_inputs') }}
    where metric = 'physical_flow'
), prices as (
    -- Multiple auction sequences cannot be compared without choosing a market session.
    select bidding_zone, event_start_utc, event_end_utc,
           case when count(*) = 1 and max(unit) = 'EUR/MWh' then max(value) end as price,
           count(*) > 1 or max(candidates) > 1 as ambiguous
    from {{ ref('market_inputs') }}
    where metric = 'day_ahead_price'
    group by bidding_zone, event_start_utc, event_end_utc
)
select f.origin, f.destination, f.event_start_utc, f.event_end_utc, f.flow_mw,
       o.price as origin_eur_mwh, d.price as destination_eur_mwh,
       d.price - o.price as spread_eur_mwh,
       f.flow_conflict or coalesce(o.ambiguous, false) or coalesce(d.ambiguous, false) as ambiguous_input
from flows f
left join prices o on o.bidding_zone = f.origin
    and o.event_start_utc = f.event_start_utc and o.event_end_utc = f.event_end_utc
left join prices d on d.bidding_zone = f.destination
    and d.event_start_utc = f.event_start_utc and d.event_end_utc = f.event_end_utc
