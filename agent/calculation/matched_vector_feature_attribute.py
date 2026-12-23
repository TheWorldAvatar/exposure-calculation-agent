from collections import defaultdict

from psycopg2 import sql
from psycopg2.extras import execute_values

from agent.calculation.shared_utils import (
    lock_result_pair,
    replace_reference_set,
    _upload_ontop_mapping,
    ensure_exposure_result_tables,
    get_iri_to_point_dict,
)
from agent.calculation.errors import EmptyReferencePopulationError
from agent.objects.exposure_dataset import get_exposure_dataset
from agent.utils import constants
from agent.utils.postgis_client import postgis_client


def relation_identifier(table_name):
    return sql.Identifier(*table_name.split('.'))


def prepare_result_schema():
    with postgis_client.connect() as conn, conn.cursor() as cur:
        cur.execute("""
            SELECT EXISTS (
                SELECT 1 FROM pg_attribute
                WHERE attrelid = to_regclass('exposure_result')
                  AND attname = 'matched_feature_id' AND NOT attisdropped
            )
        """)
        if cur.fetchone()[0]:
            return
        cur.execute("SELECT pg_advisory_xact_lock(hashtext('matched_vector_feature_result_schema'))")
        ensure_exposure_result_tables(cur)
        cur.execute('ALTER TABLE exposure_result ADD COLUMN IF NOT EXISTS matched_feature_id text')


def matched_vector_feature_attribute(calculation_input):
    return calculate_matched_attributes(
        calculation_input.subject, calculation_input.exposure, [calculation_input.calculation_metadata],
        publish_percentiles=calculation_input.publish_percentiles)


def calculate_matched_attributes(subject, exposure, calculations, *, publish_percentiles=False):
    """Reuse spatial inputs and votes for all outputs with identical matching settings."""
    subjects = list(dict.fromkeys(subject if isinstance(subject, list) else [subject]))
    if not subjects:
        if publish_percentiles:
            raise EmptyReferencePopulationError()
        return f'Calculated {len(calculations)} matched vector feature attributes for 0 subjects'
    points = get_iri_to_point_dict(subjects)
    if any(point.geom_type != 'Point' or point.is_empty for point in points.values()):
        raise ValueError('Matched vector calculation requires nonempty subject points')
    dataset = get_exposure_dataset(exposure)
    relation = relation_identifier(dataset.table_name)
    geometry = sql.Identifier(dataset.geometry_column or constants.VECTOR_GEOMETRY_COLUMN)
    groups = defaultdict(list)
    for metadata in calculations:
        groups[(metadata.lowerbound, metadata.upperbound, metadata.distance)].append(metadata)

    prepare_result_schema()
    with postgis_client.connect() as conn, conn.cursor() as cur:
        cur.execute(sql.SQL('SELECT * FROM {} LIMIT 0').format(relation))
        columns = {column.name for column in cur.description}
        feature_column = dataset.iri_column
        if feature_column in (None, 'iri') and feature_column not in columns:
            feature_column = 'our_id'
        if feature_column not in columns or 'year' not in columns:
            raise ValueError('Exposure relation requires a feature identifier column and year')
        feature_id = sql.Identifier(feature_column)
        cur.execute(sql.SQL("""
            CREATE TEMP TABLE matched_footprints ON COMMIT DROP AS
            SELECT feature_id, ST_Transform(geom, 3857) AS geom
            FROM (
                SELECT DISTINCT ON ({id}) {id} AS feature_id, {geometry} AS geom
                FROM {relation} WHERE {id} IS NOT NULL AND {geometry} IS NOT NULL
                ORDER BY {id}
            ) AS footprints;
            CREATE INDEX ON matched_footprints USING gist (geom);
            ANALYZE matched_footprints;

            CREATE TEMP TABLE matched_feature_years ON COMMIT DROP AS
            SELECT DISTINCT {id} AS feature_id, year
            FROM {relation} WHERE {id} IS NOT NULL AND year IS NOT NULL;
            CREATE UNIQUE INDEX ON matched_feature_years (feature_id, year);
            ANALYZE matched_feature_years;

            CREATE TEMP TABLE matched_subjects (
                subject text PRIMARY KEY, geom geometry(Point, 3857)
            ) ON COMMIT DROP;
        """).format(id=feature_id, geometry=geometry, relation=relation))
        if subjects:
            execute_values(cur, 'INSERT INTO matched_subjects VALUES %s',
                           [(subject_iri, points[subject_iri].wkt if subject_iri in points else None)
                            for subject_iri in subjects],
                           template='(%s, ST_Force2D(ST_GeomFromText(%s, 3857)))', page_size=1000)
        cur.execute('ANALYZE matched_subjects')

        for (lower, upper, distance), outputs in sorted(groups.items()):
            cur.execute("""
                CREATE TEMP TABLE matched_winners ON COMMIT DROP AS
                SELECT point.subject, winner.feature_id
                FROM matched_subjects AS point
                LEFT JOIN LATERAL (
                    WITH nearby AS MATERIALIZED (
                        SELECT feature_id, ST_Distance(geom, point.geom) AS distance
                        FROM matched_footprints
                        WHERE ST_DWithin(geom, point.geom, %s)
                    ), ranked AS (
                        SELECT nearby.*, years.year,
                               DENSE_RANK() OVER (PARTITION BY years.year ORDER BY distance) AS rank
                        FROM nearby
                        JOIN matched_feature_years AS years USING (feature_id)
                        WHERE years.year BETWEEN %s AND %s
                    ), votes AS (
                        SELECT feature_id, distance,
                               1.0::numeric / COUNT(*) OVER (PARTITION BY year) AS credit
                        FROM ranked WHERE rank = 1
                    )
                    SELECT feature_id
                    FROM votes GROUP BY feature_id, distance
                    ORDER BY ROUND(SUM(credit / (1 + distance::numeric / 10)), 12) DESC,
                             ROUND(SUM(credit), 12) DESC, distance, feature_id
                    LIMIT 1
                ) AS winner ON true
            """, (distance, lower, upper))
            cur.execute('ANALYZE matched_winners')
            for metadata in sorted(outputs, key=lambda item: item.iri):
                persist_attribute(cur, exposure, relation, feature_id, metadata, publish_percentiles)
            cur.execute('DROP TABLE matched_winners')
    if subjects:
        _upload_ontop_mapping()
    return f'Calculated {len(calculations)} matched vector feature attributes for {len(subjects)} subjects'


def persist_attribute(cur, exposure, relation, feature_id, metadata, publish_percentiles):
    # A scalar subquery rejects ambiguous output rows instead of choosing one arbitrarily.
    filters = sorted(metadata.dataset_filter.items())
    filter_sql = sql.SQL('').join(
        sql.SQL(' AND attribute.{} = %s').format(sql.Identifier(name))
        for name, _ in filters
    )
    cur.execute(sql.SQL("""
        CREATE TEMP TABLE matched_attribute_values ON COMMIT DROP AS
        SELECT winner.subject, (
            SELECT attribute.{column}::double precision
            FROM {relation} AS attribute
            WHERE attribute.{feature_id} = winner.feature_id AND attribute.year = %s{filters}
        ) AS value, winner.feature_id::text AS matched_feature_id
        FROM matched_winners AS winner
    """).format(column=sql.Identifier(metadata.column_name), relation=relation, feature_id=feature_id,
                filters=filter_sql),
                (metadata.output_year, *(value for _, value in filters)))
    cur.execute('SELECT COUNT(value), AVG(value), STDDEV_SAMP(value) FROM matched_attribute_values')
    value_count, mean, sddev = cur.fetchone()
    if publish_percentiles and not value_count:
        raise EmptyReferencePopulationError()
    lock_result_pair(cur, exposure, metadata.iri)
    set_id = None
    if publish_percentiles and value_count:
        set_id = replace_reference_set(cur, exposure, metadata.iri, mean, sddev)
    cur.execute("""
        INSERT INTO exposure_result (
            subject, exposure, calculation, value, unit, matched_feature_id, z_score, percentile, set_id
        )
        SELECT subject, %s, %s, value, '', matched_feature_id,
               CASE WHEN %s THEN (value - %s) / NULLIF(%s, 0) END,
               CASE WHEN %s AND value IS NOT NULL THEN
                   100 * CUME_DIST() OVER (PARTITION BY (value IS NULL) ORDER BY value)
               END, %s
        FROM matched_attribute_values
        ORDER BY subject
        ON CONFLICT (subject, exposure, calculation) DO UPDATE
        SET value = EXCLUDED.value, unit = EXCLUDED.unit,
            matched_feature_id = EXCLUDED.matched_feature_id,
            z_score = EXCLUDED.z_score, percentile = EXCLUDED.percentile, set_id = EXCLUDED.set_id
        WHERE EXCLUDED.set_id IS NOT NULL OR exposure_result.set_id IS NULL
    """, (exposure, metadata.iri, set_id is not None, mean, sddev,
          set_id is not None and value_count > 1, set_id))
    cur.execute('DROP TABLE matched_attribute_values')
