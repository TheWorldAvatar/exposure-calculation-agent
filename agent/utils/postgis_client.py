import psycopg2
import logging
import threading

from agent.calculation.errors import (
    CalculationCancelled,
    cancellation_requested,
    check_calculation_cancelled,
)
from contextlib import contextmanager
from urllib.parse import urlparse
from agent.utils.stack_configs import RDB_URL, RDB_PASSWORD, RDB_USER


logger = logging.getLogger(__name__)


@contextmanager
def cancellable_sql(conn):
    requested = cancellation_requested.get()
    if requested is None:
        yield
        return

    stopped = threading.Event()

    def watch():
        while not stopped.wait(0.5):
            try:
                if requested():
                    conn.cancel()
            except Exception:
                logger.warning('Could not check or interrupt SQL cancellation', exc_info=True)

    watcher = threading.Thread(target=watch, daemon=True)
    watcher.start()
    try:
        try:
            yield
        except Exception as error:
            # SQLSTATE query_canceled also covers statement timeouts.
            if getattr(error, 'pgcode', None) == '57014' and requested():
                raise CalculationCancelled() from error
            raise
    finally:
        stopped.set()
        watcher.join()


class PostGISClient:
    def __init__(self):
        jdbc_url = RDB_URL
        jdbc_url = jdbc_url[5:]
        parsed = urlparse(jdbc_url)

        self.dbname = parsed.path.lstrip('/')
        self.host = parsed.hostname
        self.port = parsed.port

    @contextmanager
    def connect(self, *, autocommit=False):
        """Own a transaction and close its connection on every exit path.

        Callers must use ``with client.connect() as conn``. Psycopg2's own
        context manages commit/rollback; the finally block ends the session,
        releasing temporary tables as well as the database connection.
        """
        conn = psycopg2.connect(
            dbname=self.dbname, user=RDB_USER, password=RDB_PASSWORD,
            host=self.host, port=self.port,
            options='-c idle_in_transaction_session_timeout=5min')
        try:
            if autocommit:
                conn.autocommit = True
                yield conn
                return
            with conn:
                check_calculation_cancelled()
                with cancellable_sql(conn):
                    yield conn
                check_calculation_cancelled()
        finally:
            conn.close()


postgis_client = PostGISClient()
