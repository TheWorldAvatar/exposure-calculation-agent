from flask import Blueprint, request
from twa import agentlogging
from agent.calculation.area_weighted_sum import area_weighted_sum
from agent.calculation.areal import areal
from agent.calculation.average import average
from agent.calculation.closest_distance import closest_distance
from agent.calculation.raster_area import raster_area
from agent.calculation.raster_sum import raster_sum
from agent.calculation.raster_average import raster_average
from agent.calculation.simple_area import simple_area
from agent.calculation.total_length import total_length
from agent.calculation.trajectory import trajectory
from agent.calculation.simple_count import simple_count
from agent.calculation.weighted_average import weighted_average
from agent.calculation.matched_vector_feature_attribute import matched_vector_feature_attribute
from agent.objects.calculation_metadata import get_calculation_metadata
import agent.utils.constants as constants
from agent.calculation.calculation_input import CalculationInput

logger = agentlogging.get_logger('dev')
calculation_blueprint = Blueprint('calculation_blueprint', __name__)

# map of RDF type of calculation to the function to call
function_map = {
    **{t: trajectory for t in constants.TRAJECTORY_TYPES},
    constants.SIMPLE_COUNT: simple_count,
    constants.AREA_WEIGHTED_SUM: area_weighted_sum,
    constants.SIMPLE_AREA: simple_area,
    constants.RASTER_SUM: raster_sum,
    constants.RASTER_AREA: raster_area,
    constants.RASTER_AVERAGE: raster_average,
    constants.CLOSEST_DISTANCE: closest_distance,
    constants.TOTAL_LENGTH: total_length,
    constants.AREAL: areal,
    constants.AVERAGE: average,
    constants.WEIGHTED_AVERAGE: weighted_average,
    constants.MATCHED_VECTOR_FEATURE_ATTRIBUTE: matched_vector_feature_attribute,
}

CALCULATE_ROUTE = '/calculate_exposure'


def do_calculation(subject, calculation, exposure, *, timeline=False, publish_percentiles=False,
                   bounds=None, scheduled=False):
    calculation_metadata = get_calculation_metadata(calculation)

    calculation_input = CalculationInput(
        subject=subject, exposure=exposure, calculation_metadata=calculation_metadata,
        publish_percentiles=publish_percentiles)

    # calls the appropriate function according to calculation rdf_type
    if timeline:
        if calculation_metadata.rdf_type not in constants.TRAJECTORY_TYPES:
            raise ValueError('Timeline processing requires a trajectory calculation')
        from agent.calculation.timeline_windows import calculate_windows
        return calculate_windows(calculation_input, bounds or {}, scheduled)
    return function_map[calculation_metadata.rdf_type](calculation_input)


@calculation_blueprint.route(CALCULATE_ROUTE, methods=['POST'])
# core agent, takes IRIs of calculation, subject, and exposure as inputs
def api():
    """
    This is the core agent to process calculations, typically triggered by APIs in 
    agent.interactor.trigger_calculation 
    Input should be a JSON payload with the following keys, with IRI(s) as their values
    1) subject (value can be an IRI array or a single IRI)
    2) exposure (single IRI)
    3) calculation (single IRI)
    """
    logger.info('Core calculation agent request received')
    request_json = request.get_json()
    if request_json.get('publish_percentiles', False) is not False:
        return {'error': 'Publish percentiles through a trigger using the registered full subject query'}, 400
    calculation = request_json['calculation']
    subject = request_json['subject']
    exposure = request_json['exposure']

    return do_calculation(subject=subject, calculation=calculation, exposure=exposure)
