-- POC step 2 (PIPELINE-4854): pairs the unresolved endpoints written by step 1.
-- Replace ENDPOINTS_TABLE (step 1 output, kind in GAP/OFF/ON) and OUTPUT_TABLE.
--
-- An unresolved OFF followed by an unresolved ON is a closed long gap; an OFF with nothing
-- after is an open gap. An ON with no OFF before it (first message in the data) is dropped.
-- A message isolated for more than 24h on both sides is an ON and an OFF at the same time:
-- the ON goes first, so it closes the previous gap before opening the next one.
-- Distance uses ST_DISTANCE (sphere), the Python detector uses geodesic (ellipsoid).
CREATE OR REPLACE TABLE `OUTPUT_TABLE`
PARTITION BY TIMESTAMP_TRUNC(start_timestamp, MONTH)
CLUSTER BY ssvid
AS
WITH endpoints AS (
  SELECT
    *
  FROM
    `ENDPOINTS_TABLE`
  WHERE
    kind IN ('OFF', 'ON')
),
paired AS (
  SELECT
    *,
    LEAD(kind) OVER w AS next_kind,
    LEAD(end_timestamp) OVER w AS next_end_timestamp,
    LEAD(end_msgid) OVER w AS next_end_msgid,
    LEAD(end_seg_id) OVER w AS next_end_seg_id,
    LEAD(end_lat) OVER w AS next_end_lat,
    LEAD(end_lon) OVER w AS next_end_lon,
    LEAD(end_ais_class) OVER w AS next_end_ais_class,
    LEAD(end_receiver_type) OVER w AS next_end_receiver_type,
    LEAD(end_distance_from_shore_m) OVER w AS next_end_distance_from_shore_m,
    LEAD(end_distance_from_port_m) OVER w AS next_end_distance_from_port_m
  FROM
    endpoints
  WINDOW w AS (
    PARTITION BY ssvid
    ORDER BY COALESCE(start_timestamp, end_timestamp), kind DESC
  )
),
long_gaps AS (
  SELECT
    gap_id,
    ssvid,
    positions_hours_before,
    positions_hours_before_ter,
    positions_hours_before_sat,
    positions_hours_before_dyn,
    start_timestamp,
    start_msgid,
    start_seg_id,
    start_lat,
    start_lon,
    start_ais_class,
    start_receiver_type,
    start_distance_from_shore_m,
    start_distance_from_port_m,
    IF(next_kind = 'ON', next_end_timestamp, NULL) AS end_timestamp,
    IF(next_kind = 'ON', next_end_msgid, NULL) AS end_msgid,
    IF(next_kind = 'ON', next_end_seg_id, NULL) AS end_seg_id,
    IF(next_kind = 'ON', next_end_lat, NULL) AS end_lat,
    IF(next_kind = 'ON', next_end_lon, NULL) AS end_lon,
    IF(next_kind = 'ON', next_end_ais_class, NULL) AS end_ais_class,
    IF(next_kind = 'ON', next_end_receiver_type, NULL) AS end_receiver_type,
    IF(next_kind = 'ON', next_end_distance_from_shore_m, NULL) AS end_distance_from_shore_m,
    IF(next_kind = 'ON', next_end_distance_from_port_m, NULL) AS end_distance_from_port_m,
    COALESCE(next_kind = 'ON', FALSE) AS is_closed
  FROM
    paired
  WHERE
    kind = 'OFF'
),
with_distance AS (
  SELECT
    *,
    ST_DISTANCE(ST_GEOGPOINT(start_lon, start_lat), ST_GEOGPOINT(end_lon, end_lat)) AS distance_m,
    TIMESTAMP_DIFF(end_timestamp, start_timestamp, SECOND) / 3600 AS duration_h
  FROM
    long_gaps
)
SELECT
  gap_id,
  ssvid,
  IF(is_closed, end_timestamp, start_timestamp) AS version,
  positions_hours_before,
  positions_hours_before_ter,
  positions_hours_before_sat,
  positions_hours_before_dyn,
  distance_m,
  duration_h,
  SAFE_DIVIDE(SAFE_DIVIDE(distance_m, duration_h), 1852) AS implied_speed_knots,
  start_timestamp,
  start_msgid,
  start_seg_id,
  start_lat,
  start_lon,
  start_ais_class,
  start_receiver_type,
  start_distance_from_shore_m,
  start_distance_from_port_m,
  end_timestamp,
  end_msgid,
  end_seg_id,
  end_lat,
  end_lon,
  end_ais_class,
  end_receiver_type,
  end_distance_from_shore_m,
  end_distance_from_port_m,
  is_closed
FROM
  with_distance
