"""Run separately from Gunicorn: python -m agent.jobs.worker."""
from twa import agentlogging
import os
import threading
import time
from uuid import uuid4

from agent.calculation.errors import (
    CalculationCancelled, EmptyReferencePopulationError, cancellation_requested,
    check_calculation_cancelled,
)

from agent.jobs.store import jobs
from agent.jobs.timeline import execute_job as execute_timeline_job

logger = agentlogging.get_logger('dev')


def execute_job(job, store, worker_id):
    kind = job['payload'].get('kind')
    if kind == 'timeline_schedule':
        from agent.jobs.schedules import execute
        return execute(job, store, worker_id)
    if kind in ('trigger_single', 'trigger_bulk'):
        from agent.interactor.trigger_calculation import run_calculation, run_bulk_calculation
        store.progress(job['id'], worker_id, 'calculating_exposure')
        execute = run_bulk_calculation if kind == 'trigger_bulk' else run_calculation
        result = execute(job['payload']['inputs'])
        return result if isinstance(result, dict) else {'message': result}
    return execute_timeline_job(job, store, worker_id)


def run_job(job, worker_id, store=jobs, execute=execute_job):
    scheduled = job.get('payload', {}).get('kind') == 'timeline_schedule'
    started = time.perf_counter()
    stopped = threading.Event()

    def keep_alive():
        while not stopped.wait(30):
            try:
                store.heartbeat(job['id'], worker_id)
                if scheduled:
                    from agent.jobs.schedules import renew
                    if not renew(job):
                        return
            except Exception:
                logger.exception('Heartbeat failed for job %s', job['id'])

    heartbeat = threading.Thread(target=keep_alive, daemon=True)
    heartbeat.start()
    token = None
    if job.get('payload', {}).get('kind') in ('trigger_single', 'trigger_bulk'):
        token = cancellation_requested.set(
            lambda: (store.get(job['id']) or {}).get('cancel_requested', False))
    try:
        check_calculation_cancelled()
        if not scheduled:
            logger.info('Starting exposure job %s', job['id'])
        result = execute(job, store, worker_id)
        store.finish(job['id'], worker_id, result=result)
        if not scheduled:
            logger.info('Exposure job %s completed successfully in %.2f seconds: %s',
                        job['id'], time.perf_counter() - started, result)
    except CalculationCancelled:
        store.finish_cancelled(job['id'], worker_id)
        logger.info('Exposure job %s was cancelled', job['id'])
    except EmptyReferencePopulationError as error:
        logger.warning('Exposure job %s: %s', job['id'], error.message)
        store.finish(job['id'], worker_id, error=error.message)
    except Exception:
        logger.exception('Exposure job %s for user %s failed after %.2f seconds',
                         job['id'], job.get('owner_id'), time.perf_counter() - started)
        # Detailed database/endpoint errors stay in logs, not API responses.
        store.finish(job['id'], worker_id, error='Exposure calculation failed; see worker logs for job ' + job['id'])
    finally:
        if token is not None:
            cancellation_requested.reset(token)
        stopped.set()
        heartbeat.join(timeout=2)


def main():
    worker_id = os.getenv('TIMELINE_WORKER_ID') or str(uuid4())
    logger.info('Background exposure worker %s started', worker_id)
    polling = os.getenv('TIMELINE_EXPOSURE_SCHEDULER_ENABLED', 'false').lower() == 'true'
    next_check = 0
    while True:
        if polling and time.monotonic() >= next_check:
            try:
                from agent.jobs.schedules import submit_due
                next_check = time.monotonic() + (2 if submit_due(jobs) else 10)
            except Exception:
                logger.exception('Could not schedule Timeline exposure')
                next_check = time.monotonic() + 30
        try:
            job = jobs.claim(worker_id)
            if job is None:
                time.sleep(2)
            else:
                run_job(job, worker_id)
        except Exception:
            logger.exception('Job queue operation failed')
            time.sleep(5)


if __name__ == '__main__':
    main()
