from contextvars import ContextVar


class CalculationCancelled(Exception):
    """The worker stopped at a cancellation checkpoint."""


cancellation_requested = ContextVar('cancellation_requested', default=None)


def check_calculation_cancelled():
    requested = cancellation_requested.get()
    if requested is not None and requested():
        raise CalculationCancelled()


class EmptyReferencePopulationError(Exception):
    """The calculation produced no values to publish."""

    message = 'No usable exposure values were returned. The existing reference percentiles were preserved.'
