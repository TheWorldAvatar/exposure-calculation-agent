import json

from agent.objects.calculation_metadata import CalculationMetadata
from agent.utils.constants import CALCULATION_TYPES
from twa import agentlogging
import uuid
import agent.utils.constants as constants

logger = agentlogging.get_logger('dev')


def initialise_calculation(calculation_metadata: CalculationMetadata):
    """
    Instantiates a calculation instance if it does not exist and returns the IRI
    """
    if calculation_metadata.rdf_type not in CALCULATION_TYPES:
        msg = 'Unsupported calculation type: ' + calculation_metadata.rdf_type
        logger.error(msg)
        logger.error('Supported types: ' + ', '.join(CALCULATION_TYPES))
        return msg

    calculation_iri = _get_calculation_iri(calculation_metadata)

    if calculation_iri is None:
        logger.info(
            'Existing calculation instance not found, instantiating a new instance')
        calculation_iri = _instantiate_calculation(calculation_metadata)
        return calculation_iri
    else:
        logger.info('Found existing calculation instance')
        return calculation_iri


def _get_calculation_iri(calculation_metadata: CalculationMetadata):
    from agent.utils.kg_client import kg_client
    var = 'calc'
    query_results = kg_client.remote_store_client.executeQuery(
        calculation_metadata.get_query(var))

    parsed_query_results = json.loads(query_results.toString())

    if len(parsed_query_results) == 0:
        return None
    elif calculation_metadata.rdf_type == constants.MATCHED_VECTOR_FEATURE_ATTRIBUTE:
        # Legacy instances may differ only by their former vote scale.
        return min(row[var] for row in parsed_query_results)
    elif len(parsed_query_results) != 1:
        raise Exception('More than 1 calculation instances queried?')
    else:
        return parsed_query_results[0][var]


def _instantiate_calculation(calculation_metadata: CalculationMetadata):
    from agent.utils.kg_client import kg_client
    calculation_iri = constants.PREFIX_EXPOSURE + \
        'calculation/' + str(uuid.uuid4())
    if calculation_metadata.rdf_type == constants.MATCHED_VECTOR_FEATURE_ATTRIBUTE:
        identity = json.dumps({
            'type': calculation_metadata.rdf_type,
            'lower': calculation_metadata.lowerbound,
            'upper': calculation_metadata.upperbound,
            'distance': calculation_metadata.distance,
            'year': calculation_metadata.output_year,
            'column': calculation_metadata.column_name,
            'filter': calculation_metadata.dataset_filter,
        }, sort_keys=True)
        calculation_iri = constants.PREFIX_EXPOSURE + 'calculation/' + str(uuid.uuid5(uuid.NAMESPACE_URL, identity))
    query = calculation_metadata.get_insert_query(
        calculation_iri=calculation_iri)
    kg_client.remote_store_client.executeUpdate(query)

    return calculation_iri
