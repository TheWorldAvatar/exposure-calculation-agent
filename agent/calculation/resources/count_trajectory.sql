WITH midpoints AS (
    SELECT ST_MakePoint(x, y) AS geom, SUM(hours) AS hours
    FROM unnest(%(xs)s::double precision[], %(ys)s::double precision[],
                %(hours)s::double precision[]) AS intervals(x, y, hours)
    GROUP BY x, y
)
SELECT COALESCE(SUM(m.hours), 0.0) AS exposure_result
FROM midpoints m
JOIN {TEMP_TABLE} f ON ST_DWithin(f.wkb_geometry, m.geom, %(DISTANCE_PLACEHOLDER)s);
