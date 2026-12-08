import csv
import io
import re
from collections import defaultdict
from decimal import Decimal, ROUND_HALF_EVEN

from flask import Response
from psycopg2 import sql
from psycopg2.extras import execute_values
from shapely import wkt

from agent.calculation.matched_vector_feature_attribute import prepare_result_schema, relation_identifier
from agent.calculation.shared_utils import get_iri_to_point_dict_4326
from agent.interactor.trigger_calculation import get_dataset_iri
from agent.objects.calculation_metadata import get_calculation_metadata
from agent.objects.exposure_dataset import get_exposure_dataset
from agent.utils import constants
from agent.utils.postgis_client import postgis_client


HEIGHTS = ('h1', 'h2', 'h3', 'h4', 'h5')


def export_ggva(inputs, get_subjects, get_labels):
    if not isinstance(inputs, dict) or not inputs.get('exposure_table') or not inputs.get('subject_label_query_file'):
        return {'error': 'exposure_table and subject_label_query_file are required'}, 400
    if bool(inputs.get('subject')) == bool(inputs.get('subject_query_file')):
        return {'error': 'Provide either subject or subject_query_file'}, 400
    iris = inputs.get('calculation_iris')
    if not isinstance(iris, list) or not iris or not all(
        isinstance(iri, str) and re.fullmatch(r'[a-zA-Z][a-zA-Z0-9+.-]*:[^\s<>"{}|^`\\]+', iri) for iri in iris
    ):
        return {'error': 'Provide calculation_iris from the completed trigger job'}, 400
    outputs = {}
    matching_settings = set()
    for iri in dict.fromkeys(iris):
        try:
            metadata = get_calculation_metadata(iri)
        except ValueError as exc:
            return {'error': str(exc)}, 400
        height = metadata.dataset_filter.get('height')
        if (metadata.rdf_type != constants.MATCHED_VECTOR_FEATURE_ATTRIBUTE
                or metadata.output_year not in range(2016, 2026)
                or metadata.column_name != 'visual_greenness' or height not in HEIGHTS
                or set(metadata.dataset_filter) != {'height'}):
            return {'error': 'Each calculation must select a GGVA year and a single height'}, 400
        key = (metadata.output_year, height)
        if key in outputs:
            return {'error': 'Provide only one calculation IRI per output year and height'}, 400
        outputs[key] = iri
        matching_settings.add((metadata.lowerbound, metadata.upperbound, metadata.distance))
    if len(matching_settings) != 1:
        return {'error': 'All calculations must use the same matching settings'}, 400

    subjects = inputs.get('subject') or get_subjects(inputs['subject_query_file'])
    subjects = list(dict.fromkeys(subjects if isinstance(subjects, list) else [subjects]))
    labels = {subject: label.strip() for subject, label in get_labels(
        inputs['subject_label_query_file'], subjects=subjects).items()
        if isinstance(label, str) and re.fullmatch(r'[0-9]{6}', label.strip())}
    points = get_iri_to_point_dict_4326(list(labels))
    coordinates = defaultdict(set)
    for subject, geometry in points.items():
        point = wkt.loads(geometry)
        if point.geom_type != 'Point' or point.is_empty:
            return {'error': 'GGVA export requires point geometries'}, 400
        coordinates[labels[subject]].add((point.x, point.y))

    exposure = get_dataset_iri(inputs['exposure_table'])
    relation = relation_identifier(get_exposure_dataset(exposure).table_name)
    outputs = sorted(outputs.items())
    output = io.StringIO(newline='')
    writer = csv.writer(output)
    writer.writerow(['postal_code', 'GAD1_latlon_postcode',
                     *(f'GGVA{year - 2015}_{year}_{height}' for (year, height), _ in outputs)])
    if labels and not write_postal_rows(writer, exposure, relation, labels, coordinates, outputs):
        return {'error': 'Some requested subjects or calculations have no saved run. Complete the trigger job first.'}, 409
    return Response(
        output.getvalue(), mimetype='text/csv',
        headers={'Content-Disposition': 'attachment; filename="GGVA_SGP Postal Code.csv"'},
    )


def write_postal_rows(writer, exposure, relation, labels, coordinates, outputs):
    prepare_result_schema()
    with postgis_client.connect() as conn, conn.cursor() as cur:
        cur.execute("""
            CREATE TEMP TABLE ggva_export_subjects (
                subject text PRIMARY KEY, postal_code text NOT NULL
            ) ON COMMIT DROP;
            CREATE TEMP TABLE ggva_export_outputs (
                calculation text PRIMARY KEY, year integer, height text
            ) ON COMMIT DROP;
        """)
        execute_values(cur, 'INSERT INTO ggva_export_subjects VALUES %s', list(labels.items()), page_size=1000)
        execute_values(cur, 'INSERT INTO ggva_export_outputs VALUES %s',
                       [(iri, year, height) for (year, height), iri in outputs])
        cur.execute(sql.SQL("""
            CREATE TEMP TABLE ggva_codes ON COMMIT DROP AS
            SELECT DISTINCT postal_code FROM ggva_export_subjects;
            CREATE UNIQUE INDEX ON ggva_codes (postal_code);

            CREATE TEMP TABLE ggva_direct_buildings ON COMMIT DROP AS
            SELECT DISTINCT code.postal_code, dataset.our_id
            FROM ggva_codes AS code JOIN {relation} AS dataset
              ON dataset.hdb_postal_cod = code.postal_code
            WHERE dataset.candidate_source = 'hdb';
            CREATE INDEX ON ggva_direct_buildings (postal_code);
            ANALYZE ggva_direct_buildings;
            ANALYZE ggva_export_subjects;
        """).format(relation=relation))
        cur.execute("""
            SELECT EXISTS (
                SELECT 1 FROM ggva_export_subjects AS s
                CROSS JOIN ggva_export_outputs AS o
                WHERE NOT EXISTS (
                    SELECT 1 FROM ggva_direct_buildings AS h WHERE h.postal_code = s.postal_code
                ) AND NOT EXISTS (
                    SELECT 1 FROM exposure_result AS r
                    WHERE r.exposure = %s AND r.subject = s.subject AND r.calculation = o.calculation
                )
            )
        """, (exposure,))
        if cur.fetchone()[0]:
            return False

        pivot = sql.SQL(', ').join(
            sql.SQL('MAX(value) FILTER (WHERE calculation = {})').format(sql.Literal(iri))
            for _, iri in outputs
        )
        cur.execute(sql.SQL("""
            WITH point_buildings AS (
                SELECT DISTINCT s.postal_code, r.calculation, r.matched_feature_id::bigint AS our_id
                FROM ggva_export_subjects AS s
                JOIN exposure_result AS r ON r.subject = s.subject AND r.exposure = %s
                JOIN ggva_export_outputs AS o ON o.calculation = r.calculation
                WHERE r.matched_feature_id IS NOT NULL
                  AND NOT EXISTS (
                      SELECT 1 FROM ggva_direct_buildings AS h WHERE h.postal_code = s.postal_code
                  )
            ), weighted_inputs AS (
                SELECT point.postal_code, point.calculation, a.visual_greenness AS value,
                       CASE o.height WHEN 'h1' THEN a.h1_weight WHEN 'h2' THEN a.h2_weight
                           WHEN 'h3' THEN a.h3_weight WHEN 'h4' THEN a.h4_weight
                           WHEN 'h5' THEN a.h5_weight END AS weight
                FROM point_buildings AS point
                JOIN ggva_export_outputs AS o USING (calculation)
                JOIN {relation} AS a ON a.our_id = point.our_id AND a.year = o.year AND a.height = o.height
                UNION ALL
                SELECT h.postal_code, o.calculation, a.visual_greenness,
                       CASE o.height WHEN 'h1' THEN a.h1_weight WHEN 'h2' THEN a.h2_weight
                           WHEN 'h3' THEN a.h3_weight WHEN 'h4' THEN a.h4_weight
                           WHEN 'h5' THEN a.h5_weight END AS weight
                FROM ggva_direct_buildings AS h
                JOIN {relation} AS a ON a.our_id = h.our_id
                JOIN ggva_export_outputs AS o ON o.year = a.year AND o.height = a.height
            ), averages AS (
                SELECT postal_code, calculation, SUM(value * weight) / SUM(weight) AS value
                FROM weighted_inputs
                WHERE value >= 0 AND value <= 1 AND weight > 0 AND weight < 'Infinity'::float8
                GROUP BY postal_code, calculation
            )
            SELECT code.postal_code, {pivot}
            FROM ggva_codes AS code LEFT JOIN averages USING (postal_code)
            GROUP BY code.postal_code
            ORDER BY code.postal_code
        """).format(relation=relation, pivot=pivot), (exposure,))
        for code, *values in cur:
            writer.writerow([code, len(coordinates[code]), *(format_release_value(value) for value in values)])
    return True


def format_release_value(value):
    if value is None:
        return ''
    return str(Decimal(format(value, '.12g')).quantize(Decimal('0.001'), rounding=ROUND_HALF_EVEN))
