"""Typed edge/path handoff; no MRT knowledge or graph library is required.

CAIDA is an inferred baseline, not ground truth. Observed directions are AS-path
order, not relationship direction. Candidate edges are not hijack labels.
Loaders return Arrow tables; use Parquet batches for very large observed tables.
"""

from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from dfoh.graph.builder import TOPOLOGY_EDGES, validate_topology_publication
from dfoh.preprocessing.schemas import (
    BASELINE,
    CANDIDATE_PATHS,
    CANDIDATES,
    EDGES,
    dataset_files,
    validate_parquet,
)


def _load(path: Path | str, expected: pa.Schema) -> pa.Table:
    validate_parquet(Path(path), expected)
    return pq.read_table([str(part) for part in dataset_files(Path(path))])


def load_baseline_edges(path: Path | str) -> pa.Table:
    """Load one normalized undirected inferred CAIDA edge per row."""
    return _load(path, BASELINE)


def load_observed_edges(path: Path | str) -> pa.Table:
    """Load repeated directed observations with normalized undirected keys."""
    return _load(path, EDGES)


def load_candidate_edges(path: Path | str) -> pa.Table:
    """Load unseen normalized edges and limited observational direction flags."""
    return _load(path, CANDIDATES)


def load_candidate_paths(path: Path | str) -> pa.Table:
    """Load source-traceable paths supporting each candidate occurrence."""
    return _load(path, CANDIDATE_PATHS)


def load_topology_edges(path: Path | str) -> pa.Table:
    """Load a completed, verified simple undirected adjacency publication."""
    selected = Path(path)
    validate_topology_publication(selected)
    return _load(selected, TOPOLOGY_EDGES)
