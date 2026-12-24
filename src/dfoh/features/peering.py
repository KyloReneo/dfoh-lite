"""One-hop neighbor histograms and DFOH cosine distances (section 6.2.2)."""

import gzip
import json
import math
from collections import Counter, defaultdict
from datetime import datetime
from pathlib import Path

import ijson

from dfoh.exceptions import PipelineError
from dfoh.features.topological import Graph

PEERING = (
    "country_dist",
    "ixp_dist",
    "facility_fac_dist",
    "facility_cities_dist",
    "facility_country_dist",
)
Attributes = dict[int, set[str]]


def _records(path: Path, endpoint: str, cutoff: datetime):
    with path.open("rb") as stream:
        generation = next(ijson.items(stream, f"{endpoint}.meta.generated"), None)
        if generation is None or not 0 < float(generation) < cutoff.timestamp():
            raise PipelineError(f"Missing or late PeeringDB snapshot for {endpoint}")
        stream.seek(0)
        for row in ijson.items(stream, f"{endpoint}.data.item"):
            if row.get("updated") and datetime.fromisoformat(row["updated"]) >= cutoff:
                raise PipelineError(f"Post-cutoff PeeringDB record in {endpoint}")
            yield row


def load_attributes(peeringdb: Path, as_org: Path, cutoff: datetime) -> list[Attributes]:
    """Prefer PeeringDB organization countries over CAIDA. Deduplicate per neighbor."""
    orgs = {}
    networks = {}
    with gzip.open(as_org, "rt", encoding="utf-8") as source:
        for line in source:
            if not line.strip() or line.startswith("#"):
                continue
            row = json.loads(line)
            if "asn" in row:
                networks[int(row["asn"])] = row["organizationId"]
            elif "country" in row:
                orgs[row["organizationId"]] = row["country"]
    countries = {asn: orgs[org] for asn, org in networks.items() if orgs.get(org)}
    if not countries:
        raise PipelineError("AS Organizations contains no ASN-country associations")
    pdb_orgs = {r["id"]: r["country"] for r in _records(peeringdb, "org", cutoff)}
    for row in _records(peeringdb, "net", cutoff):
        if country := pdb_orgs.get(row["org_id"]):
            countries[int(row["asn"])] = country
    attributes: list[Attributes] = [defaultdict(set) for _ in PEERING]
    for asn, country in countries.items():
        attributes[0][asn].add(country)
    for row in _records(peeringdb, "netixlan", cutoff):
        if row.get("asn") and row.get("ix_id"):
            attributes[1][int(row["asn"])].add(str(row["ix_id"]))
    for row in _records(peeringdb, "netfac", cutoff):
        if row.get("local_asn"):
            for i, name in enumerate(("fac_id", "city", "country"), start=2):
                if row.get(name):
                    attributes[i][int(row["local_asn"])].add(str(row[name]))
    return attributes


def cosine_distance(a: Counter[str], b: Counter[str]) -> float:
    if not a or not b:
        return -1.0  # Reference sentinel, distinct from zero distance.
    dot = sum(v * b[k] for k, v in a.items())
    denominator = math.sqrt(sum(x * x for x in a.values()) * sum(y * y for y in b.values()))
    return max(0.0, min(1.0, 1.0 - dot / denominator))


def peering_features(graph: Graph, pairs: set[tuple[int, int]], attributes: list[Attributes]):
    result: dict[tuple[int, int], dict[str, float]] = {pair: {} for pair in pairs}
    nodes = {a for pair in pairs for a in pair}
    for name, mapping in zip(PEERING, attributes, strict=True):
        vectors = {
            a: Counter(x for n in graph.neighbors(a) for x in mapping.get(n, set())) for a in nodes
        }
        for a, b in pairs:
            result[a, b][name] = cosine_distance(vectors[a], vectors[b])
    return result
