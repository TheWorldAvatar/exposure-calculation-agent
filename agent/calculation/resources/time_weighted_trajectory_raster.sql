WITH buffers AS (
    SELECT interval_id, hours, ST_Transform(
        ST_Buffer(ST_MakePoint(x, y), %(DISTANCE_PLACEHOLDER)s),
        %(PROJ4_TEXT)s,
        %(RASTER_SRID)s
    ) AS geom
    FROM unnest(%(xs)s::double precision[], %(ys)s::double precision[],
                %(hours)s::double precision[])
         WITH ORDINALITY AS intervals(x, y, hours, interval_id)
),
tile_stats AS (
    SELECT b.interval_id, b.hours,
           ST_SummaryStats(ST_Clip(r.{GEOMETRY_COLUMN}, b.geom)) AS stats
           {TILE_AREA}
    FROM buffers b
    JOIN {EXPOSURE_DATASET} r
      ON ST_ConvexHull(r.{GEOMETRY_COLUMN}) && b.geom
     AND ST_Intersects(b.geom, r.{GEOMETRY_COLUMN})
    WHERE TRUE
    {DATASET_FILTERS}
),
interval_stats AS (
    SELECT interval_id, hours, SUM({TILE_VALUE}) AS value,
           SUM((stats).count) AS cell_count
    FROM tile_stats
    GROUP BY interval_id, hours
    HAVING SUM((stats).count) > 0
)
SELECT COALESCE({EXPOSURE}, 0) AS exposure_result
FROM interval_stats;
