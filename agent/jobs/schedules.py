"""PostgreSQL owns schedules. Queue entries carry a short-lived reservation token."""
import json
import os
from contextvars import ContextVar
from contextlib import closing
from functools import lru_cache
from uuid import uuid4
from agent.utils.coordination import TrajectoryBusy, restart_on_refresh

_reservation = ContextVar("exposure_reservation", default=None)


def connect(**kwargs):
    from agent.utils.postgis_client import postgis_client
    return postgis_client.connect(**kwargs)


@lru_cache(maxsize=1)
def initialize():
    with connect() as conn, conn.cursor() as cur:
        cur.execute("SELECT pg_advisory_xact_lock(hashtext('timeline_exposure_schedule'))")
        cur.execute("""
            CREATE TABLE IF NOT EXISTS timeline_exposure_schedule (
                id uuid PRIMARY KEY,
                owner_id text NOT NULL,
                calculation_iri text NOT NULL,
                dataset_iri text NOT NULL,
                settings jsonb NOT NULL,
                next_check timestamptz NOT NULL DEFAULT now(),
                last_success timestamptz,
                reservation uuid,
                status text NOT NULL DEFAULT 'pending',
                UNIQUE(owner_id, calculation_iri, dataset_iri)
            )
        """)
        cur.execute("""CREATE INDEX IF NOT EXISTS timeline_exposure_due
                       ON timeline_exposure_schedule(next_check)""")


@restart_on_refresh
def resolve(payload):
    from agent.interactor.initialise_calculation import initialise_calculation
    from agent.objects.calculation_metadata import CalculationMetadata

    metadata = CalculationMetadata(rdf_type=payload['rdf_type'], distance=payload['distance'],
                                   dataset_filter=payload['dataset_filter'])
    # Serialize the KG lookup-and-create operation across API and worker processes.
    with connect(autocommit=True) as conn, conn.cursor() as cur:
        cur.execute("SELECT pg_advisory_lock(hashtext('timeline_calculation_iri'))")
        return initialise_calculation(metadata)


def register(owner, settings):
    initialize()
    calculation = resolve(settings)
    with connect() as conn, conn.cursor() as cur:
        cur.execute("""
            INSERT INTO timeline_exposure_schedule
                (id, owner_id, calculation_iri, dataset_iri, settings)
            VALUES (%s,%s,%s,%s,%s)
            ON CONFLICT(owner_id, calculation_iri, dataset_iri)
            DO UPDATE SET settings=EXCLUDED.settings RETURNING id
        """, (str(uuid4()), owner, calculation, settings['dataset_iri'],
              json.dumps(settings, allow_nan=False)))
        return dict(id=str(cur.fetchone()[0]), calculation_iri=calculation)


def list_schedules(owner):
    initialize()
    with connect() as conn, conn.cursor() as cur:
        cur.execute("""SELECT id, calculation_iri, settings, status, last_success, next_check
                       FROM timeline_exposure_schedule WHERE owner_id=%s ORDER BY id""", (owner,))
        return [dict(id=str(uid), calculation_iri=calc, settings=settings, status=status,
                     last_success=last.isoformat() if last else None, next_check=due.isoformat())
                for uid, calc, settings, status, last, due in cur.fetchall()]


@restart_on_refresh
def remove(owner, uid):
    from agent.interactor.trajectory_timeline import get_owned_point_iris
    from agent.calculation.timeline_windows import lock_points
    from agent.utils.ts_client import TimeSeriesClient
    from agent.utils.constants import PREFIX_EXPOSURE

    initialize()
    points = get_owned_point_iris(owner)
    with connect() as conn, conn.cursor() as cur:
        # Publication also takes point locks before the schedule row.
        lock_points(cur, points)
        cur.execute("""SELECT calculation_iri, dataset_iri FROM timeline_exposure_schedule
                       WHERE owner_id=%s AND id=%s FOR UPDATE""", (owner, str(uid)))
        row = cur.fetchone()
        if not row:
            return False
        calculation, dataset = row
        cur.execute("SELECT to_regclass('exposure_result')")
        if points and cur.fetchone()[0]:
            # Ontop derives the result and derivation IRIs from this row.
            cur.execute("""SELECT id, subject FROM exposure_result
                           WHERE subject = ANY(%s) AND calculation=%s AND exposure=%s
                             AND set_id IS NULL AND value IS NULL FOR UPDATE""",
                        (points, calculation, dataset))
            for rid, point in cur.fetchall():
                iri = PREFIX_EXPOSURE + 'result/' + str(rid)
                client = TimeSeriesClient(point)
                if client.has_time_series(iri):
                    client.delete_data([iri])
                cur.execute('DELETE FROM exposure_result WHERE id=%s', (rid,))
        cur.execute("DELETE FROM timeline_exposure_schedule WHERE id=%s", (str(uid),))
        return True


def submit_due(store):
    initialize()
    reservation = str(uuid4())
    with connect() as conn, conn.cursor() as cur:
        cur.execute("""
            UPDATE timeline_exposure_schedule SET status='queued', reservation=%s,
                next_check=now()+interval '15 minutes'
            WHERE id=(SELECT id FROM timeline_exposure_schedule WHERE next_check<=now()
                      ORDER BY next_check LIMIT 1 FOR UPDATE SKIP LOCKED)
            RETURNING id, owner_id
        """, (reservation,))
        row = cur.fetchone()
    if row:
        store.enqueue(dict(kind='timeline_schedule', schedule_id=str(row[0]),
                           reservation=reservation), owner_id=row[1])
    return bool(row)


def ownership(job):
    return job['payload']['schedule_id'], job['owner_id'], job['payload']['reservation']


def renew(job):
    with connect() as conn, conn.cursor() as cur:
        cur.execute("""UPDATE timeline_exposure_schedule
                       SET next_check=clock_timestamp()+interval '15 minutes'
                       WHERE id=%s AND owner_id=%s AND reservation=%s
                         AND next_check>clock_timestamp()""", ownership(job))
        return cur.rowcount == 1


def check_reservation(cur):
    identity = _reservation.get()
    if identity:
        cur.execute("""SELECT 1 FROM timeline_exposure_schedule
                       WHERE id=%s AND owner_id=%s AND reservation=%s
                         AND next_check>clock_timestamp()""", identity)
        if not cur.fetchone():
            raise RuntimeError("Schedule cancelled or superseded")


def fence_publication(connection):
    """Called on the JDBC transaction publishing all devices for one window."""
    identity = _reservation.get()
    if identity:
        with closing(connection.prepareStatement("""
                SELECT 1 FROM timeline_exposure_schedule
                WHERE id=?::uuid AND owner_id=? AND reservation=?::uuid
                  AND next_check>clock_timestamp() FOR UPDATE
                """)) as stmt:
            for index, value in enumerate(identity, 1):
                stmt.setString(index, str(value))
            with closing(stmt.executeQuery()) as rows:
                if not rows.next():
                    raise RuntimeError("Schedule cancelled or superseded")


def execute(job, store, worker_id):
    from agent.interactor.trajectory_timeline import get_owned_point_iris
    from agent.calculation.api import do_calculation

    interval = max(1, int(os.getenv('TIMELINE_CHECK_SECONDS', '300')))
    with connect() as conn, conn.cursor() as cur:
        cur.execute("""SELECT calculation_iri, dataset_iri FROM timeline_exposure_schedule
                       WHERE id=%s AND owner_id=%s AND reservation=%s
                         AND next_check>clock_timestamp()""", ownership(job))
        row = cur.fetchone()
        if not row:
            return {'message': 'Schedule cancelled or superseded'}
    token = _reservation.set(ownership(job))
    error = None
    try:
        store.progress(job['id'], worker_id, 'checking_processing_windows')
        points = get_owned_point_iris(job['owner_id'])
        message, status = ('Waiting for GPS observations', 200)
        if points:
            message, status = do_calculation(subject=points, calculation=row[0],
                                             exposure=row[1], timeline=True, scheduled=True)
        if not 200 <= status < 300:
            raise RuntimeError(message)
        state = 'waiting' if message.startswith('Waiting') else 'checked'
    except TrajectoryBusy:
        state, message = 'waiting', 'Waiting for trajectory lock'
    except Exception as exc:
        state, error = 'failed', exc
    finally:
        _reservation.reset(token)
    with connect() as conn, conn.cursor() as cur:
        cur.execute("""
            UPDATE timeline_exposure_schedule SET status=%s, reservation=NULL,
                last_success=CASE WHEN %s THEN clock_timestamp() ELSE last_success END,
                next_check=clock_timestamp()+%s * interval '1 second'
            WHERE id=%s AND owner_id=%s AND reservation=%s AND next_check>clock_timestamp()
        """, (state, state == 'checked', interval, *ownership(job)))
        if not cur.rowcount and not error:
            return {'message': 'Schedule cancelled or superseded'}
    if error:
        raise error
    return {'message': message, 'calculation_iri': row[0]}
