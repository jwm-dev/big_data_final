-- Implemented optimization for Milestone 3 Part 4 requirement
-- Query: Silver build representative query
-- Change: add BROADCAST hint on metadata side (alias m)

-- BEFORE
WITH silver_enriched AS (
  SELECT
    r.review_id,
    r.asin,
    r.parent_asin,
    r.user_id,
    r.rating,
    r.helpful_vote_capped,
    r.event_ts,
    m.store,
    m.price_usd
  FROM silver_reviews r
  LEFT JOIN silver_meta m
    ON r.parent_asin = m.parent_asin
)
SELECT
  COUNT(*) AS row_count,
  AVG(rating) AS avg_rating,
    AVG(CASE WHEN store IS NULL THEN 1.0 ELSE 0.0 END) AS pct_missing_store,
    MAX(current_timestamp()) AS run_ts
FROM silver_enriched;

-- AFTER
WITH silver_enriched AS (
  SELECT /*+ BROADCAST(m) */
    r.review_id,
    r.asin,
    r.parent_asin,
    r.user_id,
    r.rating,
    r.helpful_vote_capped,
    r.event_ts,
    m.store,
    m.price_usd
  FROM silver_reviews r
  LEFT JOIN silver_meta m
    ON r.parent_asin = m.parent_asin
)
SELECT
  COUNT(*) AS row_count,
  AVG(rating) AS avg_rating,
    AVG(CASE WHEN store IS NULL THEN 1.0 ELSE 0.0 END) AS pct_missing_store,
    MAX(current_timestamp()) AS run_ts
FROM silver_enriched;
