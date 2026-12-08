import json
import math
import uuid
from agent.utils import constants
from dateutil.parser import parse

from agent.utils.stack_configs import BLAZEGRAPH_URL


class CalculationMetadataException(ValueError):
    """Exception for CalculationMetadata"""


class CalculationMetadata():
    def __init__(self, rdf_type, distance: float = None, upperbound=None, lowerbound=None, iri=None,
                 dataset_filter=None, column_name=None, *, output_year=None):
        self.rdf_type = rdf_type
        self.distance = distance
        self.upperbound = upperbound
        self.lowerbound = lowerbound
        self.iri = iri
        self.dataset_filter = {} if dataset_filter is None else dataset_filter
        self.column_name = column_name
        self.output_year = output_year
        if rdf_type == constants.MATCHED_VECTOR_FEATURE_ATTRIBUTE:
            self._validate_match_settings()

    def _validate_match_settings(self):
        try:
            for field in ('lowerbound', 'upperbound', 'output_year'):
                value = str(getattr(self, field))
                setattr(self, field, int(value))
            self.distance = float(self.distance)
        except (TypeError, ValueError) as exc:
            raise CalculationMetadataException(
                'Matched vector calculations require integer years and a distance'
            ) from exc
        if not (1 <= self.lowerbound <= self.upperbound <= 9999 and 1 <= self.output_year <= 9999):
            raise CalculationMetadataException('Use valid years and an ordered voting window')
        if not math.isfinite(self.distance) or self.distance < 0:
            raise CalculationMetadataException('distance must be finite and nonnegative')
        if self.distance == 0:
            self.distance = 0.0
        if not isinstance(self.column_name, str) or not self.column_name.strip():
            raise CalculationMetadataException('column_name is required')
        if not isinstance(self.dataset_filter, dict) or any(
            not isinstance(key, str) or not key or type(value) not in (str, bool, int, float)
            or (isinstance(value, float) and not math.isfinite(value))
            for key, value in self.dataset_filter.items()
        ):
            raise CalculationMetadataException('dataset_filter must map column names to scalar values')

    def get_string(self) -> str:
        name = self.rdf_type.rstrip("/").split("/")[-1]
        return f"{name}, distance={self.distance}, column={self.column_name}, filter={self.dataset_filter}."

    def get_query(self, var: str) -> str:
        query = f"""
        PREFIX xsd: <http://www.w3.org/2001/XMLSchema#>
        SELECT DISTINCT ?{var}
        WHERE {{
            SERVICE<{BLAZEGRAPH_URL}> {{
                ?{var} a <{self.rdf_type}>.
                {self.__get_where_clauses(var)}
            }}
        }}
        """
        return query

    def get_insert_query(self, calculation_iri: str) -> str:
        insert_triples = [f"<{calculation_iri}> a <{self.rdf_type}>."]
        if self.distance is not None:
            insert_triples.append(
                f"<{calculation_iri}> <{constants.HAS_DISTANCE}> {self.distance}.")

        if self.upperbound is not None and is_integer(self.upperbound):
            insert_triples.append(
                f"<{calculation_iri}> <{constants.HAS_UPPERBOUND}> {self.upperbound}.")
        elif self.upperbound is not None and is_datetime(self.upperbound):
            insert_triples.append(
                f"<{calculation_iri}> <{constants.HAS_UPPERBOUND}> \"{self.upperbound}\"^^xsd:dateTime.")

        if self.lowerbound is not None and is_integer(self.lowerbound):
            insert_triples.append(
                f"<{calculation_iri}> <{constants.HAS_LOWERBOUND}> {self.lowerbound}.")
        elif self.lowerbound is not None and is_datetime(self.lowerbound):
            insert_triples.append(
                f"<{calculation_iri}> <{constants.HAS_LOWERBOUND}> \"{self.lowerbound}\"^^xsd:dateTime.")

        if self.dataset_filter:
            for index, (key, value) in enumerate(sorted(self.dataset_filter.items())):
                dataset_filter_iri = constants.PREFIX_EXPOSURE + \
                    'datasetfilter/' + str(uuid.uuid4())
                if self.rdf_type == constants.MATCHED_VECTOR_FEATURE_ATTRIBUTE:
                    dataset_filter_iri = f'{calculation_iri}/filter/{index}'
                insert_triples.append(
                    f"<{dataset_filter_iri}> a <{constants.DATASET_FITLER}>.")
                insert_triples.append(
                    f"<{calculation_iri}> <{constants.HAS_DATASET_FILTER}> <{dataset_filter_iri}>.")
                insert_triples.append(
                    f"<{dataset_filter_iri}> <{constants.HAS_FILTER_COLUMN}> {json.dumps(key)}.")
                insert_triples.append(
                    f"<{dataset_filter_iri}> <{constants.HAS_FILTER_VALUE}> {format_rdf_literal(value)}.")

        if self.column_name:
            insert_triples.append(
                f"<{calculation_iri}> <{constants.HAS_COLUMN_NAME}> {json.dumps(self.column_name)}.")

        if self.output_year is not None:
            insert_triples.append(f"<{calculation_iri}> <{constants.HAS_OUTPUT_YEAR}> {self.output_year}.")

        insert_body = "\n".join(insert_triples)
        query = f"""
        PREFIX xsd: <http://www.w3.org/2001/XMLSchema#>

        INSERT DATA {{
            {insert_body}
        }}
        """
        return query

    def __get_where_clauses(self, var: str) -> str:
        if self.distance is not None:
            where_clauses = [
                f"?{var} <{constants.HAS_DISTANCE}> ?distance.",
                f"FILTER (?distance = {self.distance})"]
        else:
            where_clauses = [
                f"FILTER NOT EXISTS{{?{var} <{constants.HAS_DISTANCE}> ?distance}}."]

        if self.upperbound is not None and is_integer(self.upperbound):
            where_clauses.append(
                f"?{var} <{constants.HAS_UPPERBOUND}> ?upperbound.\n"
                f"FILTER (?upperbound = {self.upperbound})")
        elif self.upperbound is not None and is_datetime(self.upperbound):
            where_clauses.append(
                f"?{var} <{constants.HAS_UPPERBOUND}> ?upperbound.\n"
                f"FILTER (?upperbound = \"{self.upperbound}\"^^xsd:dateTime)")
        elif self.upperbound is not None:
            raise CalculationMetadataException(
                'Unsupported format of upperbound')
        else:
            where_clauses.append(
                f"FILTER NOT EXISTS{{?{var} <{constants.HAS_UPPERBOUND}> ?upperbound}}.")

        if self.lowerbound is not None and is_integer(self.lowerbound):
            where_clauses.append(
                f"?{var} <{constants.HAS_LOWERBOUND}> ?lowerbound.\n"
                f"FILTER (?lowerbound = {self.lowerbound})")
        elif self.lowerbound is not None and is_datetime(self.lowerbound):
            where_clauses.append(
                f"?{var} <{constants.HAS_LOWERBOUND}> ?lowerbound.\n"
                f"FILTER (?lowerbound = \"{self.lowerbound}\"^^xsd:dateTime)")
        elif self.lowerbound is not None:
            raise CalculationMetadataException(
                'Unsupported format of lowerbound')
        else:
            where_clauses.append(
                f"FILTER NOT EXISTS{{?{var} <{constants.HAS_LOWERBOUND}> ?lowerbound}}.")

        if self.dataset_filter:
            where_clauses.extend(get_dataset_filter_where_clauses(
                calc_var=var, dataset_filter=self.dataset_filter))
        else:
            where_clauses.append(
                f"FILTER NOT EXISTS{{?{var} <{constants.HAS_DATASET_FILTER}> ?filter.}}")

        if self.column_name is not None:
            where_clauses.append(
                f"?{var} <{constants.HAS_COLUMN_NAME}> {json.dumps(self.column_name)}.")
        else:
            where_clauses.append(
                f"FILTER NOT EXISTS{{?{var} <{constants.HAS_COLUMN_NAME}> ?column_name.}}")

        if self.rdf_type == constants.MATCHED_VECTOR_FEATURE_ATTRIBUTE:
            where_clauses.extend([
                f"?{var} <{constants.HAS_OUTPUT_YEAR}> ?output_year.",
                f"FILTER (?output_year = {self.output_year})",
            ])
        return "\n".join(where_clauses)

    def __eq__(self, other):
        return isinstance(other, CalculationMetadata) and self.iri == other.iri

    def __hash__(self):
        return hash(self.iri)


def get_dataset_filter_where_clauses(calc_var: str, dataset_filter: dict):
    where_clauses = []
    i = 0
    for key, value in dataset_filter.items():
        where_clauses.append(
            f"?{calc_var} <{constants.HAS_DATASET_FILTER}> ?filter{i}.")
        where_clauses.append(
            f"?filter{i} <{constants.HAS_FILTER_COLUMN}> {json.dumps(key)}; <{constants.HAS_FILTER_VALUE}> {format_rdf_literal(value)}.")
        i += 1

    # no extra pairs allowed
    values_block = "\n".join(
        f'({json.dumps(k)} {format_rdf_literal(v)})'
        for k, v in dataset_filter.items()
    )
    where_clauses.append(f"""
        FILTER NOT EXISTS {{
            ?{calc_var} <{constants.HAS_DATASET_FILTER}> ?fExtra .
            ?fExtra <{constants.HAS_FILTER_COLUMN}> ?c ;
                    <{constants.HAS_FILTER_VALUE}>  ?v .

            FILTER NOT EXISTS {{
                VALUES (?col ?val) {{
                    {values_block}
                }}
            FILTER (?c = ?col && ?v = ?val)
            }}
        }}          
    """)

    return where_clauses


def get_calculation_metadata(iri: str) -> CalculationMetadata:
    from agent.utils.kg_client import kg_client
    query = f"""
    SELECT DISTINCT ?rdf_type ?distance ?upperbound ?lowerbound ?filter_column ?filter_value ?filter_datatype
                    ?column_name ?output_year
    WHERE
    {{
        <{iri}> a ?rdf_type.
        OPTIONAL{{<{iri}> <{constants.HAS_DISTANCE}> ?distance.}}
        OPTIONAL{{<{iri}> <{constants.HAS_UPPERBOUND}> ?upperbound.}}
        OPTIONAL{{<{iri}> <{constants.HAS_LOWERBOUND}> ?lowerbound.}}
        OPTIONAL{{<{iri}> <{constants.HAS_COLUMN_NAME}> ?column_name.}}
        OPTIONAL{{<{iri}> <{constants.HAS_OUTPUT_YEAR}> ?output_year.}}
        OPTIONAL{{<{iri}> <{constants.HAS_DATASET_FILTER}> ?dataset_filter.
            ?dataset_filter <{constants.HAS_FILTER_COLUMN}> ?filter_column;
            <{constants.HAS_FILTER_VALUE}> ?filter_value.
            BIND(DATATYPE(?filter_value) AS ?filter_datatype)}}
    }}
    """

    query_results = json.loads(
        kg_client.remote_store_client.executeQuery(query).toString())

    rdf_type = None
    distance = None
    upperbound = None
    lowerbound = None
    column_name = None
    output_year = None
    dataset_filter = {}
    for row in query_results:
        if rdf_type is not None and rdf_type != row['rdf_type']:
            raise Exception('more than 1 rdf type')
        rdf_type = row['rdf_type']

        if distance is not None and distance != float(row['distance']):
            raise Exception('unexpected distance value')
        if 'distance' in row:
            distance = float(row['distance'])

        if 'upperbound' in row:
            if upperbound is not None and upperbound != row['upperbound']:
                raise Exception('unexpected upperbound value')
            else:
                upperbound = row['upperbound']

        if 'lowerbound' in row:
            if lowerbound is not None and lowerbound != row['lowerbound']:
                raise Exception('unexpected lowerbound value')
            else:
                lowerbound = row['lowerbound']

        if 'column_name' in row:
            column_name = row['column_name']

        if 'output_year' in row:
            if output_year is not None and output_year != row['output_year']:
                raise CalculationMetadataException('More than one output year')
            output_year = row['output_year']
        if 'filter_column' in row:
            value = row['filter_value']
            if rdf_type != constants.MATCHED_VECTOR_FEATURE_ATTRIBUTE or (
                row.get('filter_datatype') != 'http://www.w3.org/2001/XMLSchema#string'
            ):
                value = parse_value(value)
            dataset_filter[row['filter_column']] = value

    return CalculationMetadata(rdf_type=rdf_type, distance=distance, upperbound=upperbound, lowerbound=lowerbound,
                               iri=iri, dataset_filter=dataset_filter, column_name=column_name,
                               output_year=output_year)


def is_integer(s: str) -> bool:
    try:
        int(s)
        return True
    except (ValueError, TypeError):
        return False


def is_datetime(s: str) -> bool:
    try:
        parse(s)
        return True
    except (ValueError, TypeError):
        return False


def parse_value(s: str):
    # parse result from sparql query into native python type
    s_clean = s.strip()
    s_lower = s_clean.lower()

    # 1. Boolean first
    if s_lower == 'true':
        return True
    if s_lower == 'false':
        return False

    # 2. Integer check
    try:
        # Only allow pure integers
        if '.' not in s_clean:
            return int(s_clean)
    except ValueError:
        pass

    # 3. Float check
    try:
        return float(s_clean)
    except ValueError:
        pass

    # 4. Fallback: string
    return s_clean


def format_rdf_literal(value):
    if isinstance(value, str):
        return json.dumps(value)
    elif isinstance(value, bool):
        if value:
            return "true"
        else:
            return "false"
    else:
        return value
