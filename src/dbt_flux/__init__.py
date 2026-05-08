"""dbt-flux: cross-instance data transfer engine for dbt."""
from dbt_flux.core.base import SourceAdapter, TargetAdapter, WriteMode
from dbt_flux.core.transfer import TransferResult, transfer

__version__ = "0.1.0"
__all__ = [
    "SourceAdapter",
    "TargetAdapter",
    "WriteMode",
    "TransferResult",
    "transfer",
]
