-- POC step 2 check (PIPELINE-4854): daily gaps + paired long gaps vs the prod raw_gaps view.
-- Replace DAILY_TABLE (step 1 output), LONG_TABLE (pairing.sql output), RANGE_START and
-- RANGE_END (end exclusive), as in 2026-11-18 / 2026-11-26.
WITH ours AS (
  SELECT
    gap_id,
    is_closed,
    end_msgid,
    duration_h,
    distance_m,
    positions_hours_before,
    positions_hours_before_ter,
    positions_hours_before_sat,
    positions_hours_before_dyn,
    'daily' AS src
  FROM
    `DAILY_TABLE`
  WHERE
    kind = 'GAP'
  UNION ALL
  SELECT
    gap_id,
    is_closed,
    end_msgid,
    duration_h,
    distance_m,
    positions_hours_before,
    positions_hours_before_ter,
    positions_hours_before_sat,
    positions_hours_before_dyn,
    'long' AS src
  FROM
    `LONG_TABLE`
),
prod AS (
  SELECT
    *
  FROM
    `gfw-int-ais-datalake.gaps_v1.raw_gaps`
  WHERE
    start_timestamp >= 'RANGE_START'
    AND start_timestamp < 'RANGE_END'
)
SELECT
  CASE
    WHEN p.gap_id IS NULL THEN 'ours only'
    WHEN o.gap_id IS NULL THEN 'prod only'
    WHEN p.is_closed AND DATE(p.end_timestamp) >= 'RANGE_END' AND NOT o.is_closed
      THEN 'ok: ON beyond the range, open in ours'
    WHEN p.is_closed != o.is_closed THEN 'closed state mismatch'
    WHEN p.is_closed AND p.end_msgid != o.end_msgid THEN 'end message mismatch'
    WHEN (
      p.positions_hours_before != o.positions_hours_before
      OR p.positions_hours_before_ter != o.positions_hours_before_ter
      OR p.positions_hours_before_sat != o.positions_hours_before_sat
      OR p.positions_hours_before_dyn != o.positions_hours_before_dyn
    ) THEN 'position counts mismatch'
    WHEN p.is_closed AND ABS(p.duration_h - o.duration_h) > 0.001 THEN 'duration mismatch'
    WHEN p.is_closed
      AND ABS(IFNULL(p.distance_m, 0) - IFNULL(o.distance_m, 0)) > 100
      AND ABS(IFNULL(p.distance_m, 0) - IFNULL(o.distance_m, 0)) > 0.005 * p.distance_m
      THEN 'distance mismatch (> 0.5% and > 100 m)'
    ELSE 'match'
  END AS category,
  IFNULL(o.src, IF(p.is_closed AND DATE(p.end_timestamp) <= DATE_ADD(DATE(p.start_timestamp), INTERVAL 1 DAY), 'daily', 'long')) AS src,
  COUNT(*) AS n
FROM
  prod p
FULL OUTER JOIN
  ours o
ON
  p.gap_id = o.gap_id
GROUP BY
  category,
  src
ORDER BY
  category,
  src
