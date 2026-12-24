import bz2
from datetime import date

import pyarrow.parquet as pq
import pytest

from dfoh.exceptions import PipelineError
from dfoh.ingestion.caida import parse_caida
from dfoh.ingestion.manifest import read_json


def test_fixture(fixtures, tmp_path):
    source = tmp_path / "fixture.bz2"
    source.write_bytes(bz2.compress((fixtures / "caida_as_rel_sample.txt").read_bytes()))
    relationships, baseline = tmp_path / "relationships.parquet", tmp_path / "baseline.parquet"
    report = parse_caida(source, date(2024, 4, 1), relationships, baseline, 2)
    rows = pq.read_table(baseline).to_pylist()
    assert len(rows) == 3
    assert rows[0]["relationship"] == -1
    assert rows[1]["relationship"] == 0
    assert rows[2]["asn_high"] == 200000
    assert report["duplicate_rows"] == 1
    assert len(report["rejected_rows"]) == 1


@pytest.mark.parametrize("text", ["1|2|-1\n2|1|-1\n", "1|2|0\n1|2|-1\n"])
def test_conflicts(tmp_path, text):
    source = tmp_path / "fixture.txt"
    source.write_text(text)
    with pytest.raises(PipelineError, match="Conflicting"):
        parse_caida(
            source, date(2024, 4, 1), tmp_path / "rels.parquet", tmp_path / "baseline.parquet"
        )
    assert read_json(tmp_path / "caida_quality.json")["conflicts"]
    assert not (tmp_path / "baseline.parquet").exists()


def test_malformed(tmp_path):
    source = tmp_path / "fixture.txt"
    source.write_text("\n# comment\n1|1|0\n-1|2|0\n4294967296|2|0\na|2|0\n1|2|3\n1|2|0|bad\n")
    report = parse_caida(
        source, date(2024, 4, 1), tmp_path / "rels.parquet", tmp_path / "base.parquet"
    )
    assert len(report["rejected_rows"]) == 6
    assert pq.read_table(tmp_path / "base.parquet").num_rows == 0
