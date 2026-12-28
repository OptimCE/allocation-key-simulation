from enum import IntEnum, StrEnum


class SimulationStatus(IntEnum):
    PENDING = 0
    SUCCESS = 1
    FAILED = 2


class FeatureName(StrEnum):
    SIMULATION = "simulation"


# NATS JetStream stream + subject the API publishes to and the worker
# subscribes to for simulation runs (declared in core/queue/streams.json).
SIMULATION_STREAM = "SIMULATIONS"
SIMULATION_SUBJECT = "optimce.simulation.run"


class DataSource(IntEnum):
    """Where a simulation's input timeseries comes from.

    FILE is the historical path (a CSV/XLSX uploaded by the manager). CRM
    reads the same numbers straight out of the core database's
    ``meter_consumption`` for one sharing operation over a date range.
    """

    FILE = 1
    CRM = 2


class CalculationMethod(StrEnum):
    """What a prorata iteration measures each participant against, from the second on.

    Kept with each result (``simulation.calculation_method``). NULL there is a run made
    before the method was recorded; ``api/simulation/mappers.py`` says when those need to
    be run again.
    """

    # What each participant still has to cover once the iterations before have run.
    PRORATA_ON_REMAINING = "PRORATA_ON_REMAINING"
    # Their whole consumption, whatever they already received.
    PRORATA_ON_INITIAL = "PRORATA_ON_INITIAL"


class FileErrorCode(StrEnum):
    """Why the worker could not use an uploaded file (``error_code`` of the run).

    The web app translates these; ``error_params`` carries what the message
    names, and ``error_message`` the technical detail.
    """

    UNSUPPORTED_FORMAT = "FILE_UNSUPPORTED_FORMAT"
    EMPTY = "FILE_EMPTY"
    INJECTION_COLUMN_NOT_FOUND = "FILE_INJECTION_COLUMN_NOT_FOUND"  # columns
    CONSUMER_COLUMNS_MISSING = "FILE_CONSUMER_COLUMNS_MISSING"  # columns, consumers
    NON_NUMERIC_VALUE = "FILE_NON_NUMERIC_VALUE"  # column, row
    UNREADABLE = "FILE_UNREADABLE"  # anything else
