with publications as (
    select source, bidding_zone, metric, series, event_start_utc, event_end_utc,
           asserted_at_utc, source_revision, max(ingested_at_utc) as ingested_at_utc,
           count(*) as candidates,
           case when count(*) = 1 then max(value) end as value,
           case when count(*) = 1 then max(unit) end as unit,
           case when count(*) = 1 then max(revision_type) end as revision_type
    from {{ source('silver', 'assertions') }}
    where source = 'entsoe'
      and (metric <> 'generation_forecast' or
           (asserted_at_utc <= event_start_utc and ingested_at_utc <= event_start_utc))
    group by source, bidding_zone, metric, series, event_start_utc, event_end_utc,
             asserted_at_utc, source_revision
), ranked as (
    select *, row_number() over (
        partition by source, bidding_zone, metric, series, event_start_utc, event_end_utc
        order by asserted_at_utc desc, source_revision desc
    ) as publication_rank
    from publications
)
select source, bidding_zone, metric, series, event_start_utc, event_end_utc,
       asserted_at_utc, source_revision, ingested_at_utc, candidates, value, unit, revision_type
from ranked where publication_rank = 1
