WITH buffers AS (
    SELECT ST_Buffer(ST_MakePoint(x, y), %(DISTANCE_PLACEHOLDER)s) AS geom,
           SUM(hours) AS hours
    FROM unnest(%(xs)s::double precision[], %(ys)s::double precision[],
                %(hours)s::double precision[]) AS intervals(x, y, hours)
    GROUP BY x, y
)
SELECT COALESCE(SUM(ST_Area(ST_Intersection(f.wkb_geometry, b.geom)) * b.hours), 0.0)
       AS exposure_result
FROM buffers b
JOIN {TEMP_TABLE} f ON ST_Intersects(f.wkb_geometry, b.geom);
