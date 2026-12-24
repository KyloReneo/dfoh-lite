"""Cache public dated inputs for the two historical case studies, on explicit request."""

import argparse
import bz2
import csv
import ftplib
import gzip
import json
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import requests

CAIDA = "https://publicdata.caida.org/datasets/"
RANK = "https://api.asrank.caida.org/v2/graphql"
DATES = [("02", "03", "01", "01"), ("08", "17", "13", "07")]


def urls():
    for month, day, peering, quarter in DATES:
        base = f"2022{month}01"
        yield f"{CAIDA}as-relationships/serial-1/{base}.as-rel.txt.bz2"
        yield f"{CAIDA}as-organizations/2022{quarter}01.as-org2info.jsonl.gz"
        yield f"{CAIDA}peeringdb-v2/2022/{month}/peeringdb_2_dump_2022_{month}_{peering}.json"
        yield f"ftp://ftp.radb.net/radb/dbase/archive/2022/radb.db.22{month}{int(day) - 1:02}.gz"
        for stamp in ("0100", "0105") if month == "02" else ("1935", "1940"):
            yield f"https://data.ris.ripe.net/rrc00/2022.{month}/updates.2022{month}{day}.{stamp}.gz"
        yield f"https://data.ris.ripe.net/rrc00/2022.{month}/bview.2022{month}{day}.0000.gz"
        yield f"rank:{month}"


def rank(month, part):
    nodes = {}
    offset = 0
    with requests.Session() as session:
        while True:
            query = (
                f'{{asns(first:10000,offset:{offset},dateStart:"2022-{month}-01",dateEnd:"2022-{month}-02")'
                "{totalCount pageInfo{hasNextPage} edges{node{asn date cone{numberAsns}}}}}"
            )
            resp = session.get(RANK, params={"query": query}, timeout=90)
            resp.raise_for_status()
            page = resp.json()["data"]["asns"]
            for edge in page["edges"]:
                node = edge["node"]
                if node["date"] != f"2022-{month}-01":
                    raise ValueError("Wrong ASRank snapshot")
                if node.get("cone") and node["cone"]["numberAsns"] is not None:
                    nodes[int(node["asn"])] = int(node["cone"]["numberAsns"])
            offset += len(page["edges"])
            if not page["pageInfo"]["hasNextPage"] or offset >= page["totalCount"]:
                break
        if offset != page["totalCount"] or len(nodes) < 50000:
            raise ValueError("Incomplete ASRank snapshot")
    with part.open("w", newline="", encoding="ascii") as f:
        writer = csv.writer(f)
        writer.writerow(["asn", "cone"])
        writer.writerows(sorted(nodes.items()))


def download(folder, url):
    name = f"asrank-2022{url[-2:]}01.csv" if url.startswith("rank:") else url.rsplit("/", 1)[1]
    out = folder / name
    if out.exists():
        return True
    part = folder / (name + ".part")
    for attempt in range(3):
        try:
            if url.startswith("ftp:"):
                with ftplib.FTP("ftp.radb.net", timeout=75) as ftp:
                    ftp.login()
                    ftp.cwd("radb/dbase/archive/2022")
                    ftp.voidcmd("TYPE I")
                    size = ftp.size(name)
                    offset = part.stat().st_size if part.exists() else 0
                    if offset < size:
                        with part.open("ab") as f:
                            ftp.retrbinary("RETR " + name, f.write, 131072, rest=offset or None)
            elif url.startswith("rank:"):
                rank(url[-2:], part)
            else:
                # Resume large RIBs where HTTP ranges are supported.
                prior = part.stat().st_size if part.exists() and name.startswith("bview.") else 0
                headers = {"Range": f"bytes={prior}-"} if prior else {}
                with requests.get(url, headers=headers, stream=True, timeout=(25, 100)) as response:
                    response.raise_for_status()
                    if response.status_code == 206:
                        if not response.headers.get("content-range", "").startswith(
                            f"bytes {prior}-"
                        ):
                            raise ValueError("Unexpected byte range")
                    else:
                        prior = 0
                    with part.open("ab" if prior else "wb") as stream:
                        for block in response.iter_content(512 * 1024):
                            stream.write(block)
                    if "content-length" in response.headers and not response.headers.get(
                        "content-encoding"
                    ):
                        if part.stat().st_size != prior + int(response.headers["content-length"]):
                            raise ValueError("Incomplete download")
            if name.endswith((".gz", ".bz2")):
                opener = gzip.open if name.endswith(".gz") else bz2.open
                with opener(part, "rb") as f:
                    while f.read(1024 * 1024):
                        pass
            elif name.endswith(".json"):
                if not json.loads(part.read_bytes())["net"]["data"]:
                    raise ValueError("Empty PeeringDB snapshot")
            part.replace(out)
            print("Ready", name, out.stat().st_size, flush=True)
            return True
        except Exception as exc:
            print(name, attempt + 1, str(exc)[:180], flush=True)
            time.sleep(2**attempt)
    return False


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--out", type=Path, required=True)
    args = p.parse_args()
    args.out.mkdir(exist_ok=True, parents=True)
    with ThreadPoolExecutor(6) as pool:
        if not all(list(pool.map(lambda url: download(args.out, url), urls()))):
            raise SystemExit("Some inputs unavailable, see log")
