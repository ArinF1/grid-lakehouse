select bidding_zone, metric, series, event_start_utc, event_end_utc, revision_type,
       asserted_at_utc, source_revision, value, unit, candidates > 1 as ordering_conflict
from {{ ref('market_inputs') }}
where metric in ('imbalance_price', 'imbalance_volume')
