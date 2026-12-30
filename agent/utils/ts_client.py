from twa import agentlogging
from contextlib import contextmanager
from psycopg2 import sql
from agent.utils.postgis_client import postgis_client
from agent.utils.stack_gateway import stack_clients_view
from agent.utils.stack_configs import STACK_OUTGOING, RDB_USER, RDB_URL, RDB_PASSWORD

logger = agentlogging.get_logger('dev')


class TimeSeriesException(Exception):
    """Raise in case of exception when using the TimeSeriesClient."""


class TimeSeriesClient:

    def __init__(self, point_iri=None):
        try:
            self.tsclient = stack_clients_view.TimeSeriesClientFactory.getInstance(
                [STACK_OUTGOING], [point_iri])

            self.rdb_remote_client = stack_clients_view.RemoteRDBStoreClient(
                RDB_URL, RDB_USER, RDB_PASSWORD)
        except Exception as ex:
            logger.error("Unable to initialise TimeSeriesClient.")
            raise TimeSeriesException(
                "Unable to initialise TimeSeriesClient.") from ex

    @contextmanager
    def connect(self):
        """
        Create context manager for RDB connection using getConnection method of Java
        TimeSeries client (i.e. to ensure connection is closed after use)
        """
        conn = None
        try:
            conn = self.rdb_remote_client.getConnection()
            statement = conn.createStatement()
            try:
                statement.execute("SET idle_in_transaction_session_timeout = '5min'")
            finally:
                statement.close()
            yield conn
        finally:
            if conn is not None:
                conn.close()

    @staticmethod
    def create_time_series(times: list, data_iri_list: list, values: list):
        """
        Create Java TimeSeries object

        Arguments:
            times (list): List of time stamps
            dataIRIs (list): List of dataIRIs
            values (list): List of list of values per dataIRI     
        """
        try:
            timeseries = stack_clients_view.TimeSeries(
                times, data_iri_list, values)
        except Exception as ex:
            logger.error("Unable to create TimeSeries object.")
            raise TimeSeriesException("Unable to create timeseries.") from ex

        return timeseries

    def add_time_series(self, time_series):
        with self.connect() as conn:
            self.tsclient.addTimeSeriesData(time_series, conn)
        logger.info('Uploaded time series data')

    def add_columns(self, time_series_iri, data_iri: list, class_list: list):
        with self.connect() as conn:
            self.tsclient.addColumnsToExistingTimeSeries(
                time_series_iri, data_iri, class_list, None, conn)
        logger.info('Added new columns')

    def has_time_series(self, data_iri):
        """Check whether the data IRI is registered in SQL."""
        with self.connect() as conn:
            return self.tsclient.checkDataHasTimeSeries(data_iri, conn)

    @staticmethod
    def promote_integer_result(data_iri):
        """Move an Ontop result to double precision without replacing its IRI."""
        with postgis_client.connect() as conn, conn.cursor() as cur:
            cur.execute("""
                SELECT table_schema
                FROM information_schema.tables
                WHERE table_name = 'time_series_data_iri'
            """)
            matches = []
            for (schema,) in cur.fetchall():
                iri_table = sql.Identifier(schema, 'time_series_data_iri')
                type_table = sql.Identifier(schema, 'time_series_data_type')
                cur.execute(sql.SQL("""
                    SELECT i.data_iri_index, c.column_name, c.data_type
                    FROM {} i
                    JOIN {} t USING (data_type_index)
                    JOIN information_schema.columns c ON c.column_name = t.data_type
                    WHERE i.data_iri = %s AND c.table_schema = %s
                      AND c.table_name = 'time_series_data'
                    FOR UPDATE OF i
                """).format(iri_table, type_table), (data_iri, schema))
                matches.extend((schema, *row) for row in cur.fetchall())

            if len(matches) != 1:
                raise TimeSeriesException(f'Cannot locate unique Ontop storage for {data_iri}')
            schema, index, source_column, source_type = matches[0]
            if source_type == 'double precision':
                return
            if source_type != 'integer':
                raise TimeSeriesException(f'Unexpected storage type for {data_iri}: {source_type}')

            cur.execute(sql.SQL("""
                SELECT t.data_type_index, c.column_name
                FROM {} t
                JOIN information_schema.columns c ON c.column_name = t.data_type
                WHERE c.table_schema = %s AND c.table_name = 'time_series_data'
                  AND c.data_type = 'double precision'
                  AND c.column_name <> 'time_as_number'
            """).format(sql.Identifier(schema, 'time_series_data_type')), (schema,))
            targets = cur.fetchall()
            if len(targets) != 1:
                raise TimeSeriesException(f'Cannot locate unique double storage for {data_iri}')
            target_index, target_column = targets[0]
            cur.execute(sql.SQL("""
                UPDATE {} SET {} = {}, {} = NULL WHERE data_iri_index = %s
            """).format(
                sql.Identifier(schema, 'time_series_data'),
                sql.Identifier(target_column), sql.Identifier(source_column), sql.Identifier(source_column),
            ), (index,))
            cur.execute(sql.SQL("""
                UPDATE {} SET data_type_index = %s WHERE data_iri_index = %s
            """).format(sql.Identifier(schema, 'time_series_data_iri')), (target_index, index))

    def delete_data(self, data_list: list):
        with self.connect() as conn:
            for data_iri in data_list:
                self.tsclient.deleteIndividualTimeSeries(data_iri, conn)
        logger.info('Deleted time series data')

    def init_time_series(self, data_iri: list, class_list: list):
        with self.connect() as conn:
            self.tsclient.bulkInitTimeSeries(
                [data_iri], [class_list], [''], 4326, conn)
        logger.info('Initialised time series data')
