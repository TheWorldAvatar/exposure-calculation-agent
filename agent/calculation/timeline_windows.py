"""Select complete TripAgent windows across all of a user's trajectories."""
from dataclasses import replace
from datetime import datetime, timezone
from uuid import UUID
import json

from psycopg2 import sql
from shapely import wkt
from twa import agentlogging

from agent.utils import constants
from agent.utils.coordination import acquire_points, restart_on_refresh

logger = agentlogging.get_logger('dev')


def lock_points(cur, points, *, session=False):
    acquire_points(cur, points, session=session)


def measures(kg, point):
    query = f"""
        SELECT DISTINCT ?trip ?session ?window WHERE {{
            <{point}> <{constants.HAS_TIME_SERIES}> ?series .
            OPTIONAL {{ ?trip <{constants.HAS_TIME_SERIES}> ?series ; a <{constants.TRIP}> }}
            OPTIONAL {{ ?session <{constants.HAS_TIME_SERIES}> ?series ; a <{constants.SESSION_ID}> }}
            OPTIONAL {{ ?window <{constants.HAS_TIME_SERIES}> ?series ;
                a <{constants.PREFIX_EXPOSURE}TripProcessingWindowID> }}
        }}
    """
    # The GPS series must exist even when no trip or window has been assigned.
    rows = json.loads(kg.remote_store_client.executeQuery(query, required=True).toString())
    if len(rows) != 1:
        raise ValueError('Missing or ambiguous Timeline measures')
    return rows[0]


def registrations(cur, iris):
    """Resolve Ontop physical columns once per job, never from request identifiers."""
    cur.execute("SELECT table_schema FROM information_schema.tables WHERE table_name='time_series_data_iri'")
    result = {}
    for (schema,) in cur.fetchall():
        cur.execute(sql.SQL("""
            SELECT i.data_iri, i.data_iri_index, t.data_type
            FROM {} i JOIN {} t USING (data_type_index)
            WHERE i.data_iri = ANY(%s)
        """).format(sql.Identifier(schema, 'time_series_data_iri'),
                    sql.Identifier(schema, 'time_series_data_type')), (list(iris),))
        for iri, index, column in cur.fetchall():
            if iri in result:
                raise ValueError('Ambiguous time series registration')
            result[iri] = sql.Identifier(schema, 'time_series_data'), index, column
    return result


def source_query(registry, fields, numeric):
    """Use the native timestamp to join sparse measures, including missing results."""
    joins, params, values = [], [], {}
    axis = sql.Identifier('time_as_number' if numeric else 'time_as_timestamp')
    for name in ('point', 'window', 'trip', 'session', 'result'):
        iri = fields.get(name)
        if not iri or (name == 'result' and iri not in registry):
            values[name] = sql.SQL('NULL')
            continue
        table, index, column = registry[iri]
        alias = sql.Identifier(name)
        values[name] = sql.SQL('{}.{}').format(alias, sql.Identifier(column))
        if name == 'point':
            base = sql.SQL(' FROM {} AS "point" ').format(table)
            point_index = index
        else:
            joins.append(sql.SQL(' LEFT JOIN {} AS {} ON {}.{} = "point".{} AND {}.data_iri_index = %s '
                                 ).format(table, alias, alias, axis, axis, alias))
            params.append(index)
    stamp = sql.SQL('"point".{}').format(axis)
    source = (base + sql.SQL('').join(joins)
              + sql.SQL(' WHERE "point".data_iri_index = %s AND {} IS NOT NULL ').format(values['point']))
    params.append(point_index)
    return source, params, values, stamp


def as_utc(value):
    if isinstance(value, datetime):
        return value.astimezone(timezone.utc) if value.tzinfo else value.replace(tzinfo=timezone.utc)
    return datetime.fromtimestamp(float(value), timezone.utc)


def select_windows(spans, bounds, scheduled):
    lower, upper = (datetime.fromisoformat(bounds[k]) if bounds.get(k) else None
                    for k in ('lowerbound', 'upperbound'))
    pending = []
    for key, (first, last, missing) in spans.items():
        if scheduled and not missing:
            continue
        if (lower and last < lower) or (upper and first > upper):
            continue
        pending.append(key)
    return sorted(pending, key=lambda k: spans[k][0])


def snapshot(rows, labelled):
    rows.sort(key=lambda row: (row[0], row[1]))
    points, labels, native, timestamps, sources, sessions = [], [], [], [], [], []
    seen = set()
    for stamp, point, java_time, geometry, label, session in rows:
        if labelled:
            if label is None or session is None or not str(session).strip():
                raise ValueError('Incomplete trip or session within processing window')
            label = int(label)
            if timestamps and stamp == timestamps[-1] and label != labels[-1]:
                raise ValueError('Conflicting trip indices at the same timestamp')
            if label and label in seen and label != labels[-1]:
                raise ValueError('Nonzero trip index repeated within processing window')
            seen.add(label)
            labels.append(label)
            sessions.append(session)
        points.append(wkt.loads(geometry))
        native.append(java_time)
        timestamps.append(stamp)
        sources.append(point)
    return (points, labels, native, timestamps, sources), sessions


@restart_on_refresh
def calculate_windows(calculation_input, bounds, scheduled):
    from agent.calculation.trajectory import trajectory, _get_exposure_result
    from agent.utils.kg_client import kg_client
    from agent.utils.postgis_client import postgis_client

    with postgis_client.connect(autocommit=True) as conn, conn.cursor() as cur:
        # connect() closes this dedicated session on every exit. Keep point locks
        # across read commits so trip publication and deletion cannot interleave.
        lock_points(cur, calculation_input.subject, session=True)
        from agent.jobs.schedules import check_reservation
        check_reservation(cur)
        inputs = {p: measures(kg_client, p) for p in calculation_input.subject}
        labelled = any('trip' in m or 'window' in m for m in inputs.values())
        ready = {}
        for point, fields in inputs.items():
            if labelled and not {'trip', 'window'} <= fields.keys():
                continue
            fields['point'] = point
            fields['result'] = _get_exposure_result(replace(calculation_input, subject=point))
            ready[point] = fields
        if not ready:
            return 'Waiting for trip detection', 200
        registry = registrations(cur, {iri for m in ready.values() for iri in m.values() if iri})
        queries, spans = {}, {}
        for point, fields in ready.items():
            numeric = kg_client.get_java_time_class(point) == 'java.lang.Double'
            query = source_query(registry, fields, numeric)
            source, params, v, stamp = query
            if labelled:
                source += sql.SQL(' AND {} IS NOT NULL ').format(v['window'])
            queries[point] = source, params, v, stamp, numeric
            cur.execute(sql.SQL('SELECT {}, MIN({}), MAX({}), bool_or({} IS NULL) ').format(
                v['window'], stamp, stamp, v['result']) + source + sql.SQL(' GROUP BY 1'), params)
            for key, first, last, missing in cur.fetchall():
                if labelled:
                    UUID(str(key))
                first, last = as_utc(first), as_utc(last)
                a, b, incomplete = spans.get(key, (first, last, False))
                spans[key] = min(a, first), max(b, last), missing or incomplete

        pending = select_windows(spans, bounds, scheduled)
        # A bounded batch releases locks and the worker regularly during backfill.
        batch = pending[:8] if scheduled else pending
        if scheduled and batch:
            logger.info('Starting scheduled exposure calculation %s for dataset %s '
                        '(%d windows, %d remaining)', calculation_input.calculation_metadata.iri,
                        calculation_input.exposure, len(batch), len(pending) - len(batch))
        for key in batch:
            check_reservation(cur)
            rows = []
            for point, (source, params, v, stamp, numeric) in queries.items():
                where = sql.SQL(' AND {} = %s').format(v['window']) if labelled else sql.SQL('')
                cur.execute(sql.SQL('SELECT {}, ST_AsText({}), {}, {} ').format(
                    stamp, v['point'], v['trip'], v['session']) + source + where,
                    params + ([key] if labelled else []))
                data = cur.fetchall()
                if not data:
                    continue
                native = ([float(row[0]) for row in data] if numeric else
                          kg_client.convert_input_time_for_timeseries(
                              [as_utc(row[0]).isoformat().replace('+00:00', 'Z') for row in data], point))
                rows.extend((as_utc(t), point, n, geom, label, session)
                            for (t, geom, label, session), n in zip(data, native, strict=True))
            item = replace(calculation_input, timeline_snapshot=snapshot(rows, labelled))
            # Autocommit releases SELECT locks before JDBC registers new columns.
            message, status = trajectory(item, timeline=True)
            if not 200 <= status < 300:
                return message, status
        if not spans:
            return 'Waiting for trip detection or GPS observations', 200
        return f'Calculated {len(batch)} windows, {len(pending) - len(batch)} pending', 200
