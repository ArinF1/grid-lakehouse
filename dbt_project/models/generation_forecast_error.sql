with paired as (
    select bidding_zone, series, event_start_utc, event_end_utc,
           max(case when metric = 'generation_forecast' and unit = 'MW' then value end) as forecast_mw,
           max(case when metric = 'generation_actual' and unit = 'MW' then value end) as actual_mw,
           max(candidates) > 1 as ordering_conflict
    from {{ ref('market_inputs') }}
    where metric in ('generation_forecast', 'generation_actual')
    group by bidding_zone, series, event_start_utc, event_end_utc
)
select *, actual_mw - forecast_mw as error_mw
from paired
