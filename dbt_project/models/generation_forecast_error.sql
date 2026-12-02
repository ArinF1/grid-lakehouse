with intervals as (
    select distinct source, bidding_zone, series, event_start_utc, event_end_utc
    from {{ source('silver', 'assertions') }}
    where source = 'entsoe' and metric in ('generation_forecast', 'generation_actual')
), paired as (
    select source, bidding_zone, series, event_start_utc, event_end_utc,
           max(case when metric = 'generation_forecast' and unit = 'MW' then value end) as forecast_mw,
           max(case when metric = 'generation_actual' and unit = 'MW' then value end) as actual_mw,
           max(candidates) > 1 as ordering_conflict
    from {{ ref('market_inputs') }}
    where metric in ('generation_forecast', 'generation_actual')
    group by source, bidding_zone, series, event_start_utc, event_end_utc
)
select i.*, p.forecast_mw, p.actual_mw, coalesce(p.ordering_conflict, false) as ordering_conflict,
       p.actual_mw - p.forecast_mw as error_mw
from intervals i left join paired p using (source, bidding_zone, series, event_start_utc, event_end_utc)
