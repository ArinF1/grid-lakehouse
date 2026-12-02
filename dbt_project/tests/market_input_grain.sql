select source, bidding_zone, metric, series, event_start_utc, event_end_utc
from {{ ref('market_inputs') }}
group by source, bidding_zone, metric, series, event_start_utc, event_end_utc
having count(*) <> 1
    or min(candidates) < 1
    or max(case when candidates > 1 and value is not null then 1 else 0 end) = 1
    or max(case when metric = 'generation_forecast' and
                (asserted_at_utc > event_start_utc or ingested_at_utc > event_start_utc)
                then 1 else 0 end) = 1
