SELECT eligible.*,
       DENSE_RANK() OVER (
           PARTITION BY source, bidding_zone, metric, series, event_start_utc, event_end_utc
           ORDER BY asserted_at_utc DESC, source_revision DESC
       ) AS revision_rank,
       COUNT(*) OVER (
           PARTITION BY source, bidding_zone, metric, series, event_start_utc, event_end_utc,
                        asserted_at_utc, source_revision
       ) > 1 AS ordering_conflict
FROM eligible
