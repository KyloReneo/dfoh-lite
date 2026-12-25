"""Dated input selection, integrity checks and resumable public archive downloads."""

import bz2
import csv
import ftplib
import gzip
import json
import re
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta
from pathlib import Path

import ijson
import requests

from dfoh.ingestion.manifest import read_json, sha256_file, write_json
from dfoh.ingestion.ripe_ris import build_ris_file_url, generate_update_filenames

CAIDA = "https://publicdata.caida.org/datasets/"
RIS = "https://data.ris.ripe.net/rrc00/"
ASRANK = "https://api.asrank.caida.org/v2/graphql"
ONE_DAY = timedelta(days=1)


class Unavailable(RuntimeError):
    """The archive has no snapshot with this date."""


def http(url, part):
    prior = part.stat().st_size if part.exists() else 0
    headers = {"Accept-Encoding": "identity"}
    if prior:
        headers["Range"] = f"bytes={prior}-"
    with requests.get(url, headers=headers, stream=True, timeout=(25, 120)) as response:
        if response.status_code in (404, 410):
            raise Unavailable(url)
        if response.status_code == 416 and prior:
            part.unlink()
        response.raise_for_status()
        if response.status_code == 206:
            span = re.fullmatch(
                r"bytes (\d+)-(\d+)/(\d+)", response.headers.get("content-range", "")
            )
            if not span or int(span[1]) != prior:
                raise ValueError("Invalid byte range")
            expected = int(span[3])
        else:
            prior = 0
            expected = (
                int(response.headers.get("content-length", 0))
                if not response.headers.get("content-encoding")
                else 0
            )
        with part.open("ab" if prior else "wb") as stream:
            for block in response.iter_content(256 * 1024):
                stream.write(block)
        if expected and part.stat().st_size != expected:
            raise OSError("Truncated HTTP download")


def ftp_radb(url, part):
    with ftplib.FTP("ftp.radb.net", timeout=75) as ftp:
        ftp.login()
        year, name = url.split("/")[-2:]
        try:
            ftp.cwd("radb/dbase/archive/" + year)
            ftp.voidcmd("TYPE I")
            size = ftp.size(name)
            if not size:
                raise ValueError("Missing or empty RADb archive")
        except ftplib.error_perm as exc:
            if str(exc).startswith("550"):
                raise Unavailable(url) from exc
            raise
        prior = part.stat().st_size if part.exists() else 0
        if prior > size:
            part.unlink()
            prior = 0
        if prior < size:
            with part.open("ab") as stream:
                ftp.retrbinary("RETR " + name, stream.write, 131072, rest=prior or None)
        if part.stat().st_size != size:
            raise OSError("Truncated RADb archive")


def rank(day, part):
    nodes = {}
    offset = 0
    with requests.Session() as session:
        while True:
            query = (
                f'{{asns(first:10000,offset:{offset},dateStart:"{day}",dateEnd:"{day + ONE_DAY}")'
                "{totalCount pageInfo{hasNextPage} edges{node{asn date cone{numberAsns}}}}}"
            )
            response = session.get(ASRANK, params={"query": query}, timeout=90)
            response.raise_for_status()
            payload = response.json()
            if payload.get("errors") or not payload.get("data"):
                raise ValueError(f"ASRank returned no usable data for {day}")
            page = payload["data"]["asns"]
            if not offset and not page["edges"]:
                raise Unavailable(str(day))
            if not page["edges"]:
                raise ValueError("Missing ASRank page")
            for edge in page["edges"]:
                node = edge["node"]
                if node["date"] != day.isoformat():
                    raise Unavailable(str(day))
                if node.get("cone") and node["cone"]["numberAsns"] is not None:
                    nodes[int(node["asn"])] = int(node["cone"]["numberAsns"])
            offset += len(page["edges"])
            if not page["pageInfo"]["hasNextPage"] or offset >= page["totalCount"]:
                break
        if offset != page["totalCount"] or not nodes:
            raise ValueError("Incomplete ASRank pages")
    with part.open("w", newline="", encoding="ascii") as f:
        writer = csv.writer(f)
        writer.writerow(["asn", "cone"])
        writer.writerows(sorted(nodes.items()))


def validate(path, name):
    if not path.stat().st_size:
        raise ValueError("Empty file")
    if name.endswith((".gz", ".bz2")):
        opener = gzip.open if name.endswith(".gz") else bz2.open
        with opener(path, "rb") as f:
            if not f.read(1):
                raise ValueError("Empty archive")
            while f.read(1024 * 1024):
                pass
    elif name.endswith(".json"):
        dump = json.loads(path.read_bytes())
        if not all(dump[e]["data"] for e in ("org", "net", "netfac", "netixlan")):
            raise ValueError("Incomplete PeeringDB data")
    elif name.endswith(".csv"):
        with path.open(encoding="ascii") as f:
            records = csv.reader(f)
            if next(records, None) != ["asn", "cone"] or not next(records, None):
                raise ValueError("Invalid ASRank file")


class Cache:
    def __init__(self, root: Path):
        self.root = root
        root.mkdir(exist_ok=True, parents=True)

    def get(self, url, name=None, day=None):
        name = name or url.rsplit("/", 1)[1]
        path = self.root / name
        marker = self.root / (name + ".source.json")
        info = read_json(marker)
        if path.exists():
            digest = sha256_file(path)
            if info:
                if info.get("sha256") != digest or info.get("url") != url:
                    raise ValueError(f"Cached source changed: {path}")
            else:
                validate(path, name)
                write_json(marker, dict(url=url, sha256=digest, origin="preloaded"))
            return path
        part = path.with_name(name + ".part")
        for attempt in range(5):
            try:
                print("Fetching", name, flush=True)
                if url == ASRANK:
                    rank(day, part)
                elif url.startswith("ftp:"):
                    ftp_radb(url, part)
                else:
                    http(url, part)
                try:
                    validate(part, name)
                except (ValueError, OSError, EOFError, KeyError):
                    part.unlink(missing_ok=True)
                    raise
                part.replace(path)
                write_json(marker, dict(url=url, sha256=sha256_file(path), origin="download"))
                return path
            except Unavailable:
                raise
            except (OSError, ftplib.Error, ValueError, KeyError, EOFError) as exc:
                if attempt == 4:
                    raise RuntimeError(f"Failed to download {name}: {exc}") from exc
                print(f"Retrying {name} after {exc}", flush=True)
                time.sleep(2**attempt)
        raise RuntimeError(name)

    def prior(self, kind, cutoff):
        day = cutoff.date() - ONE_DAY
        if kind in ("relations", "cones", "org"):
            day = day.replace(day=1)
            if kind == "org":
                day = day.replace(month=((day.month - 1) // 3) * 3 + 1)
        for _ in range(31 if kind in ("pdb", "radb") else 6):
            try:
                if kind == "relations":
                    return self.get(f"{CAIDA}as-relationships/serial-1/{day:%Y%m%d}.as-rel.txt.bz2")
                if kind == "cones":
                    return self.get(ASRANK, f"asrank-{day:%Y%m%d}.csv", day)
                if kind == "org":
                    return self.get(f"{CAIDA}as-organizations/{day:%Y%m%d}.as-org2info.jsonl.gz")
                if kind == "pdb":
                    path = self.get(
                        f"{CAIDA}peeringdb-v2/{day:%Y/%m}/peeringdb_2_dump_{day:%Y_%m_%d}.json"
                    )
                    with path.open("rb") as f:
                        times = []
                        for endpoint in ("org", "net", "netfac", "netixlan"):
                            f.seek(0)
                            times.append(
                                float(next(ijson.items(f, endpoint + ".meta.generated"), 0))
                            )
                    if min(times) > 0 and max(times) < cutoff.timestamp():
                        return path
                elif kind == "radb":
                    stamps = [day.strftime("%Y%m%d"), day.strftime("%y%m%d")]
                    if day.year <= 2022:
                        stamps.reverse()
                    for stamp in stamps:
                        try:
                            return self.get(
                                f"ftp://ftp.radb.net/radb/dbase/archive/{day.year}/radb.db.{stamp}.gz"
                            )
                        except Unavailable:
                            continue
                else:
                    raise ValueError(kind)
            except Unavailable:
                pass
            day -= ONE_DAY
            if kind in ("relations", "cones", "org"):
                day = day.replace(day=1)
                if kind == "org":
                    day = day.replace(month=((day.month - 1) // 3) * 3 + 1)
        raise ValueError(f"No usable historical {kind} snapshot before {cutoff}")


def opening(start):
    return start.replace(hour=start.hour // 8 * 8, minute=0, second=0, microsecond=0)


def gather(cache, start: datetime, end: datetime):
    rib = opening(start)
    files = {}
    with ThreadPoolExecutor(max_workers=5) as pool:
        jobs = {
            k: pool.submit(cache.prior, k, start)
            for k in ("relations", "cones", "org", "pdb", "radb")
        }
        for key, ts in (("rib", rib), ("previous", rib - timedelta(hours=8))):
            jobs[key] = pool.submit(
                cache.get, build_ris_file_url(RIS, f"bview.{ts:%Y%m%d.%H%M}.gz")
            )
        for name in generate_update_filenames(rib, end):
            jobs[name] = pool.submit(cache.get, build_ris_file_url(RIS, name))
        for key, job in jobs.items():
            files[key] = job.result()
    return files
