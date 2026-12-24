"""Parser-independent records and source provenance."""

from datetime import datetime, timedelta
from typing import Literal

from pydantic import Field, field_validator

from dfoh.config import StrictModel
from dfoh.constants import MAX_ASN


class MRTRecord(StrictModel):
    event_time: datetime
    collector: str
    record_type: Literal["rib", "update"]
    message_type: Literal["announcement", "withdrawal"]
    peer_asn: int | None = Field(None, ge=0, le=MAX_ASN)
    peer_ip: str | None = None
    prefix: str
    as_path_raw: str | None = None
    next_hop: str | None = None
    source_file: str

    @field_validator("event_time")
    @classmethod
    def aware_utc(cls, value: datetime) -> datetime:
        if value.utcoffset() != timedelta(0):
            raise ValueError("event_time must be timezone-aware UTC")
        return value


class SourceEntry(StrictModel):
    original_url: str
    local_path: str
    byte_size: int
    sha256: str
    download_timestamp: datetime
    http_status: int | None = None
