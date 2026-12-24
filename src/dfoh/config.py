"""Strict configuration for a historical, UTC, IPv4 batch."""

import os
from copy import deepcopy
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Annotated, Literal, Self

import yaml
from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    StringConstraints,
    field_validator,
    model_validator,
)

from dfoh.paths import workspace_root

SafeName = Annotated[str, StringConstraints(pattern=r"^[A-Za-z0-9][A-Za-z0-9_.-]*$")]
HttpsURL = Annotated[str, StringConstraints(pattern=r"^https://[^/\s]+/")]


class StrictModel(BaseModel):
    model_config = ConfigDict(extra="forbid")


class RunConfig(StrictModel):
    run_id: SafeName = "rrc00-2024-04-15-v1"
    detection_date: date = date(2024, 4, 15)
    timezone: Literal["UTC"] = "UTC"
    random_seed: int = 42


class CaidaConfig(StrictModel):
    base_url: HttpsURL = "https://data.caida.org/datasets/as-relationships/serial-1/"
    snapshot_date: date = date(2024, 4, 1)
    relationships_file: SafeName = "20240401.as-rel.txt.bz2"
    customer_cones_enabled: Literal[False] = False
    customer_cones_file: None = None


class RisConfig(StrictModel):
    base_url: HttpsURL = "https://data.ris.ripe.net/rrc00/"
    collector: Annotated[str, StringConstraints(pattern=r"^rrc\d{2}$")] = "rrc00"
    month: Annotated[str, StringConstraints(pattern=r"^\d{4}\.\d{2}$")] = "2024.04"
    rib_file: SafeName = "bview.20240415.0000.gz"
    updates_start: datetime = datetime.fromisoformat("2024-04-15T00:00:00+00:00")
    updates_end: datetime = datetime.fromisoformat("2024-04-16T00:00:00+00:00")
    update_interval_minutes: Literal[5] = 5
    historical_update_days: int = Field(1, ge=0, le=30, strict=True)
    allow_incomplete_coverage: bool = False

    @field_validator("updates_start", "updates_end")
    @classmethod
    def utc_timestamp(cls, value: datetime) -> datetime:
        if value.utcoffset() != timedelta(0):
            raise ValueError("timestamps must be timezone-aware UTC")
        if value.second or value.microsecond or value.minute % 5:
            raise ValueError("timestamps must align to five-minute UTC intervals")
        return value


class SourcesConfig(StrictModel):
    caida: CaidaConfig = Field(default_factory=CaidaConfig)
    ripe_ris: RisConfig = Field(default_factory=lambda: RisConfig.model_validate({}))


class DownloadConfig(StrictModel):
    timeout_seconds: float = Field(120, gt=0)
    retries: int = Field(4, ge=0)
    backoff_seconds: float = Field(2, ge=0)
    chunk_size_bytes: int = Field(1048576, gt=0)
    user_agent: str = "dfoh-lite/0.1"
    skip_existing_valid_files: bool = True


class ParserConfig(StrictModel):
    backend: Literal["auto", "python", "cli", "jsonl"] = "auto"
    bgpkit_command: str = "bgpkit-parser"
    batch_rows: int = Field(100000, gt=0)
    persist_mrt_records: bool = True


class FilterConfig(StrictModel):
    address_family: Literal["ipv4"] = "ipv4"
    keep_announcements: bool = True
    keep_withdrawals: bool = True
    drop_as_sets: Literal[True] = True
    drop_confederations: Literal[True] = True
    drop_loops: bool = True
    collapse_consecutive_prepends: bool = True
    drop_private_asns: bool = True
    drop_reserved_asns: bool = True


class CandidateConfig(StrictModel):
    graph_mode: Literal["undirected"] = "undirected"
    require_not_in_caida_baseline: Literal[True] = True
    min_observations: int = Field(1, ge=1)
    min_unique_paths: int = Field(1, ge=1)
    min_unique_peers: int = Field(1, ge=0)
    origin_adjacent_only: bool = False


class StorageConfig(StrictModel):
    format: Literal["parquet"] = "parquet"
    compression: Literal["zstd"] = "zstd"
    parquet_row_group_size: int = Field(100000, gt=0)


class PathsConfig(StrictModel):
    raw: Path = Path("data/raw")
    interim: Path = Path("data/interim")
    processed: Path = Path("data/processed")


class RibCompactConfig(StrictModel):
    cleanup_parts_after_success: bool = True


class Config(StrictModel):
    run: RunConfig = Field(default_factory=RunConfig)
    sources: SourcesConfig = Field(default_factory=SourcesConfig)
    download: DownloadConfig = Field(default_factory=lambda: DownloadConfig.model_validate({}))
    parser: ParserConfig = Field(default_factory=lambda: ParserConfig.model_validate({}))
    filters: FilterConfig = Field(default_factory=FilterConfig)
    candidate_detection: CandidateConfig = Field(
        default_factory=lambda: CandidateConfig.model_validate({})
    )
    storage: StorageConfig = Field(default_factory=lambda: StorageConfig.model_validate({}))
    paths: PathsConfig = Field(default_factory=PathsConfig)
    rib_compact: RibCompactConfig = Field(default_factory=RibCompactConfig)

    @model_validator(mode="after")
    def consistent_interval(self) -> Self:
        ris = self.sources.ripe_ris
        if ris.updates_end <= ris.updates_start:
            raise ValueError("updates_end must be later than updates_start")
        day = self.run.detection_date
        if (
            ris.updates_start.date() != day
            or (ris.updates_end - timedelta(microseconds=1)).date() != day
        ):
            raise ValueError("detection_date must match the entire configured interval")
        if self.sources.caida.snapshot_date > day:
            raise ValueError("CAIDA snapshot cannot be later than detection_date")
        try:
            rib_time = datetime.strptime(ris.rib_file, "bview.%Y%m%d.%H%M.gz").replace(
                tzinfo=ris.updates_start.tzinfo
            )
        except ValueError as exc:
            raise ValueError("rib_file must be bview.YYYYMMDD.HHMM.gz") from exc
        if rib_time > ris.updates_start or ris.updates_start - rib_time > timedelta(hours=8):
            raise ValueError("RIB must be at or immediately before start (within 8 hours)")
        return self


def load_config(path: Path, *, root: Path | None = None) -> Config:
    """Load YAML. An explicit root resolves both config and relative data paths.

    Without root, preserve historical working-directory behavior/checkpoint IDs.
    """
    if root is not None:
        root = workspace_root(root)
        path = path if path.is_absolute() else root / path
    with path.open(encoding="utf-8") as handle:
        data = yaml.load(handle, Loader=_UniqueKeyLoader)
    config = Config.model_validate({} if data is None else data)
    # Explicit opt-in; absence preserves saved configurations/fingerprints.
    external_data = os.environ.get("DFOH_DATA_ROOT")
    if external_data:
        data_root = Path(external_data).expanduser()
        if not data_root.is_absolute():
            raise ValueError("DFOH_DATA_ROOT must be an absolute path")
        for name in ("raw", "interim", "processed"):
            setattr(config.paths, name, data_root / name)
    if root is not None:
        for name in ("raw", "interim", "processed"):
            value = getattr(config.paths, name).expanduser()
            setattr(config.paths, name, value if value.is_absolute() else root / value)
    return config


def legacy_configuration(value: dict) -> dict | None:
    """One-way historical_update_days migration; no other default coercion."""
    ris = value.get("sources", {}).get("ripe_ris", {})
    if type(ris.get("historical_update_days")) is not int or ris["historical_update_days"] != 1:
        return None
    result = deepcopy(value)
    del result["sources"]["ripe_ris"]["historical_update_days"]
    return result


def configuration_matches(saved: dict, current: dict) -> bool:
    """Exact modern identity or an unchanged legacy config missing only this field."""
    return saved == current or saved == legacy_configuration(current)


def metadata_matches(saved: object, current: object) -> bool:
    """Compare wrappers strictly, allowing compatibility only for complete config objects."""
    if isinstance(saved, dict) and isinstance(current, dict):
        if "sources" in current and "run" in current and "parser" in current:
            return configuration_matches(saved, current)
        return saved.keys() == current.keys() and all(metadata_matches(saved[k], current[k]) for k in current)
    if isinstance(saved, list) and isinstance(current, list):
        return len(saved) == len(current) and all(metadata_matches(a, b) for a, b in zip(saved, current, strict=True))
    return saved == current


class _UniqueKeyLoader(yaml.SafeLoader):
    """Safe YAML with duplicate keys rejected instead of silently overwritten."""

    def construct_mapping(self, node: yaml.MappingNode, deep: bool = False) -> dict:
        self.flatten_mapping(node)
        result = {}
        for key_node, value_node in node.value:
            key = self.construct_object(key_node, deep=deep)
            try:
                duplicate = key in result
            except TypeError as exc:
                raise ValueError(f"Unhashable YAML key at line {key_node.start_mark.line + 1}") from exc
            if duplicate:
                raise ValueError(f"Duplicate YAML key {key!r} at line {key_node.start_mark.line + 1}")
            result[key] = self.construct_object(value_node, deep=deep)
        return result
