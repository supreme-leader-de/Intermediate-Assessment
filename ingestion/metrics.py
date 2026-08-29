from dataclasses import dataclass
from datetime import datetime


@dataclass
class IngestionMetrics:

    dataset: str
    records_read: int
    records_written: int
    processing_time_seconds: float
    status: str
    timestamp: str


def create_metrics(
    dataset,
    records_read,
    records_written,
    processing_time_seconds,
    status
):

    return IngestionMetrics(
        dataset=dataset,
        records_read=records_read,
        records_written=records_written,
        processing_time_seconds=processing_time_seconds,
        status=status,
        timestamp=datetime.now().isoformat()
    )