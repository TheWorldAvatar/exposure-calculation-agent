"""Start the HTTP server and configurable independent calculation workers."""
import os
import signal
import subprocess
import sys
import time
from pathlib import Path
from uuid import uuid4
from agent.jobs.store import shared_store, start_queue_server


def launch_worker(environment):
    worker_id = str(uuid4())
    child = subprocess.Popen([sys.executable, '-m', 'agent.jobs.worker'],
                             start_new_session=True,
                             env=dict(environment, TIMELINE_WORKER_ID=worker_id))
    return child, worker_id


def check_workers(workers, children, environment):
    store = shared_store()
    for child, worker_id in list(workers.items()):
        if child.poll() is None:
            continue
        print(f"Replacing exited Timeline worker {worker_id}", flush=True)
        # Only signal the process group we created for this specific worker.
        try:
            os.killpg(child.pid, signal.SIGTERM)
        except ProcessLookupError:
            pass
        store.abandon_worker(worker_id)
        children.remove(child)
        del workers[child]
        replacement, identity = launch_worker(environment)
        children.append(replacement)
        workers[replacement] = identity



def api_command(debug=False):
    if debug:
        return [sys.executable, '-X', 'frozen_modules=off', '-m', 'debugpy', '--listen', '0.0.0.0:5678',
                '--wait-for-client', '-m', 'flask', 'run', '--no-reload', '-h', '0.0.0.0', '-p', '5000']
    return ['gunicorn', '--bind', '0.0.0.0:5000', '--timeout', '600',
            '-w', '1', '--threads', '4', 'agent.app:app']


def signal_process_group(child, signum):
    """Include Java gateway children when stopping a service process."""
    try:
        os.killpg(child.pid, signum)
    except ProcessLookupError:
        pass


def stop_children(children):
    for child in children:
        signal_process_group(child, signal.SIGTERM)
    deadline = time.monotonic() + 8
    for child in children:
        try:
            child.wait(timeout=max(0.1, deadline - time.monotonic()))
        except subprocess.TimeoutExpired:
            signal_process_group(child, signal.SIGKILL)
            child.wait()


def main():
    debug = '--debug' in sys.argv
    worker_count = 0
    if not debug:
        worker_count = int(os.environ.get('EXPOSURE_WORKER_CONCURRENCY', '4'))
        if worker_count < 1:
            raise ValueError('EXPOSURE_WORKER_CONCURRENCY must be a positive integer')

    # twa.agentlogging creates this directory on import, which can race across workers.
    (Path.home() / '.twa' / 'logs').mkdir(parents=True, exist_ok=True)
    stopping = False

    def stop(signum, frame):
        nonlocal stopping
        stopping = True

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    environment = os.environ.copy()
    environment.update(start_queue_server())
    if debug:
        environment['EXPOSURE_DEBUG_WORKER'] = '1'
    children = []
    result = 0
    try:
        workers = {}
        for _ in range(worker_count):
            child, identity = launch_worker(environment)
            workers[child] = identity
            children.append(child)
        children.append(subprocess.Popen(api_command(debug=debug),
                                         start_new_session=True, env=environment))
        while not stopping:
            if any(child.poll() is not None for child in children if child not in workers):
                result = 1  # Let the container orchestrator restart the service.
                break
            check_workers(workers, children, environment)
            time.sleep(0.5)
    finally:
        stop_children(children)
    return result


if __name__ == '__main__':
    sys.exit(main())
