import bz2

import pyarrow.parquet as pq
import pytest

from dfoh.exceptions import PipelineError
from dfoh.ingestion.customer_cones import ingest_customer_cones
from dfoh.ingestion.manifest import sha256_file, write_json
from dfoh.preprocessing.cone_enrichment import enrich_cones
from dfoh.preprocessing.dfoh_export import export_new_edges
from tests.unit.test_dfoh_export import prepare


def test_nulls_alignment_effective_and_multisets(config, tmp_path):
    candidate, routes, edges, checkpoint = prepare(config, tmp_path)
    export = tmp_path / "export"
    export_new_edges(candidate, routes, edges, checkpoint, export, expected_candidates=1, expected_evidence=2)
    raw = tmp_path / "raw/20240401.ppdc-ases.txt.bz2"
    raw.parent.mkdir()
    raw.write_bytes(bz2.compress(b"# inferred clique:\n# total size: 3\n1 1 2\n2 2\n3 3 2 1\n"))
    write_json(raw.parent / "manifest.json", {"files": {raw.name: {"original_url": "https://example.org/" + raw.name,
        "byte_size": raw.stat().st_size, "sha256": sha256_file(raw)}}})
    cones = tmp_path / "cones"
    ingest_customer_cones(raw, cones)
    out = tmp_path / "enriched"
    m = enrich_cones(export, cones, out, expected=(1, 2))
    c = pq.read_table(out / "dfoh_new_edges_customer_cones.parquet").to_pylist()[0]
    assert c["asn_low_customer_cone_size"] == 3
    assert c["asn_low_effective_customer_cone_size"] == 2
    assert c["asn_high_customer_cone_size"] is None
    assert c["customer_cone_size_ratio"] is None
    assert c["customer_cone_coverage_status"] == "one_missing"
    es = pq.read_table(out / "dfoh_new_edge_evidence_customer_cones.parquet").to_pylist()
    assert es[0] == es[1]
    assert es[0]["as_path_customer_cone_sizes"] == [1, 3, None]
    assert es[0]["as_path_customer_cone_found"] == [True, True, False]
    assert m["duplicates"]["dfoh_new_edge_evidence"]["excess_rows"] == 1
    with pytest.raises(PipelineError, match="already exists"):
        enrich_cones(export, cones, out, expected=(1, 2))