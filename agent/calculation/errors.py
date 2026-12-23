class EmptyReferencePopulationError(Exception):
    """The calculation produced no values to publish."""

    message = 'No usable exposure values were returned. The existing reference percentiles were preserved.'
