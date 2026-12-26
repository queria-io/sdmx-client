"""Read SDMX 2.1 REST APIs (OECD, Eurostat, ECB, ILO, BIS, ...).

    source = Source("https://sdmx.oecd.org/public/rest")
    flow = next(f for f in dataflows(source) if f.id == "DSD_KEI@DF_KEI")
    download(source, flow, Path("data/data.csv"))
    convert(Path("data/data.csv"), structure(source, flow), Path("data"), flow)

Structures are read as SDMX-ML and values as SDMX-CSV. ``convert`` turns any
dataflow, whatever its dimensions, into the same four Parquet files:

- series.parquet: dataflow, series_key, dimensions, attributes
- observations.parquet: dataflow, series_key, time_period, value, attributes
- dimensions.parquet: dataflow, position, dimension, name
- codes.parquet: dataflow, dimension, code, name (only codes used by the values)

``series_key`` joins the dimension codes with ``.``. ``convert`` needs DuckDB
(``pip install "sdmx-client[convert]"``).
"""

import csv
import time
import xml.etree.ElementTree as ET
from dataclasses import dataclass, field
from http.client import IncompleteRead
from pathlib import Path
from urllib.parse import quote

from sdmx_client import _http as http

STRUCTURE = "{http://www.sdmx.org/resources/sdmxml/schemas/v2_1/structure}"
COMMON = "{http://www.sdmx.org/resources/sdmxml/schemas/v2_1/common}"
XML_LANG = "{http://www.w3.org/XML/1998/namespace}lang"

STRUCTURE_XML = "application/vnd.sdmx.structure+xml;version=2.1"
DATA_CSV = "application/vnd.sdmx.data+csv;version=1.0.0"


@dataclass
class Source:
    """An SDMX REST endpoint. ``interval`` is the pause between requests in seconds."""

    base_url: str
    user_agent: str = "sdmx-client"
    interval: float = 3.0
    language: str = "en"
    data_accept: str = DATA_CSV  # ECB rejects the version parameter; use "text/csv"
    _last: float = field(default=float("-inf"), repr=False)

    def get(self, path: str, accept: str, timeout: float = 600) -> bytes:
        self._wait()
        return http.fetch(
            f"{self.base_url.rstrip('/')}/{path}",
            headers={"Accept": accept, "User-Agent": self.user_agent},
            timeout=timeout,
        )

    def _wait(self) -> None:
        wait = self._last + self.interval - time.monotonic()
        if wait > 0:
            time.sleep(wait)
        self._last = time.monotonic()


@dataclass(frozen=True)
class Dataflow:
    agency: str
    id: str
    version: str
    name: str
    description: str

    @property
    def key(self) -> str:
        """Identifies the dataflow across versions."""
        return f"{self.agency}:{self.id}"


@dataclass(frozen=True)
class Structure:
    dimensions: list[tuple[str, str]]  # (id, name), in series key order
    series_attributes: list[str]  # attached to a series, group or dataset
    observation_attributes: list[str]  # attached to each value
    codes: dict[str, dict[str, str]]  # dimension id -> code -> name


def _name(element: ET.Element, language: str) -> str:
    names = {n.get(XML_LANG): (n.text or "").strip() for n in element.findall(f"{COMMON}Name")}
    return names.get(language) or next(iter(names.values()), "")


def _description(element: ET.Element, language: str) -> str:
    texts = {n.get(XML_LANG): (n.text or "").strip() for n in element.findall(f"{COMMON}Description")}
    return texts.get(language) or next(iter(texts.values()), "")


def dataflows(source: Source) -> list[Dataflow]:
    """List every dataflow of the source, latest versions only.

    Dataflows moved to another API (``isExternalReference``) are left out: this
    API serves neither their structure nor their values.
    """
    root = ET.fromstring(source.get("dataflow/all/all/latest", STRUCTURE_XML))
    return [
        Dataflow(
            agency=e.get("agencyID", ""),
            id=e.get("id", ""),
            version=e.get("version", ""),
            name=_name(e, source.language),
            description=_description(e, source.language),
        )
        for e in root.iter(f"{STRUCTURE}Dataflow")
        if e.get("isExternalReference") != "true"
    ]


def _ref(parent: ET.Element | None) -> ET.Element | None:
    return None if parent is None else parent.find("Ref")


def structure(source: Source, flow: Dataflow) -> Structure:
    """Return the dimensions, attributes and code names of a dataflow."""
    path = f"dataflow/{quote(flow.agency)}/{quote(flow.id)}/{quote(flow.version)}?references=descendants"
    root = ET.fromstring(source.get(path, STRUCTURE_XML))

    dataflow = next(e for e in root.iter(f"{STRUCTURE}Dataflow") if e.get("id", "").lower() == flow.id.lower())
    dsd_ref = _ref(dataflow.find(f"{STRUCTURE}Structure"))
    dsd = next(
        e
        for e in root.iter(f"{STRUCTURE}DataStructure")
        if dsd_ref is None
        or (e.get("agencyID"), e.get("id")) == (dsd_ref.get("agencyID"), dsd_ref.get("id"))
    )

    concepts = {
        (scheme.get("agencyID"), scheme.get("id"), c.get("id")): _name(c, source.language)
        for scheme in root.iter(f"{STRUCTURE}ConceptScheme")
        for c in scheme.iter(f"{STRUCTURE}Concept")
    }
    # The codes of a measure dimension are the concepts of a scheme.
    codelists = {
        (cl.get("agencyID"), cl.get("id"), cl.get("version")): {
            c.get("id", ""): _name(c, source.language) for c in cl.iter(f"{STRUCTURE}{item}")
        }
        for scheme, item in (("ConceptScheme", "Concept"), ("Codelist", "Code"))
        for cl in root.iter(f"{STRUCTURE}{scheme}")
    }

    def concept_name(component: ET.Element) -> str:
        ref = _ref(component.find(f"{STRUCTURE}ConceptIdentity"))
        if ref is None:
            return ""
        return concepts.get((ref.get("agencyID"), ref.get("maintainableParentID"), ref.get("id")), "")

    def codes_of(component: ET.Element) -> dict[str, str]:
        ref = _ref(component.find(f"{STRUCTURE}LocalRepresentation/{STRUCTURE}Enumeration"))
        if ref is None:
            return {}
        key = (ref.get("agencyID"), ref.get("id"), ref.get("version"))
        found = codelists.get(key)
        if found is not None:
            return found
        # A reference without a version matches on id alone.
        return next((v for (a, i, _), v in codelists.items() if (a, i) == key[:2]), {})

    dims = sorted(
        (
            d
            for d in dsd.iterfind(f".//{STRUCTURE}DimensionList/*")
            if d.tag in (f"{STRUCTURE}Dimension", f"{STRUCTURE}MeasureDimension")
        ),
        key=lambda d: int(d.get("position") or 0),
    )
    time_dimensions = {d.get("id") for d in dsd.iter(f"{STRUCTURE}TimeDimension")}
    series_attributes, observation_attributes = [], []
    for a in dsd.iterfind(f".//{STRUCTURE}AttributeList/{STRUCTURE}Attribute"):
        relationship = a.find(f"{STRUCTURE}AttributeRelationship")
        # An attribute that also depends on time varies within a series.
        on_observation = relationship is not None and (
            relationship.find(f"{STRUCTURE}PrimaryMeasure") is not None
            or any(d.get("id") in time_dimensions for d in relationship.iterfind(f"{STRUCTURE}Dimension/Ref"))
        )
        (observation_attributes if on_observation else series_attributes).append(a.get("id", ""))

    return Structure(
        dimensions=[(d.get("id", ""), concept_name(d)) for d in dims],
        series_attributes=series_attributes,
        observation_attributes=observation_attributes,
        codes={d.get("id", ""): codes_of(d) for d in dims},
    )


def _check_last_row(path: Path) -> None:
    """Raise IncompleteRead, which is retried, when the last row was cut short.

    Some services end a truncated body as a complete response.
    """
    with open(path, "rb") as f:
        header = f.readline()
        size = f.seek(0, 2)
        f.seek(max(0, size - (1 << 16)))
        last = f.read().rpartition(b"\n")[2]
    if last and last.count(b",") < header.count(b","):
        raise IncompleteRead(last)


def download(source: Source, flow: Dataflow, path: Path, key: str = "all", timeout: float = 1800) -> None:
    """Stream the values of a dataflow to ``path`` as SDMX-CSV.

    ``key`` selects series, e.g. ``"A.JPN."``.
    """
    url = f"{source.base_url.rstrip('/')}/data/{quote(flow.agency)},{quote(flow.id)},{quote(flow.version)}/{key}"
    path.parent.mkdir(parents=True, exist_ok=True)
    source._wait()
    http.download(
        url,
        path,
        headers={"Accept": source.data_accept},
        user_agent=source.user_agent,
        timeout=timeout,
        check=_check_last_row,
    )


def _quoted(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _identifier(value: str) -> str:
    return '"' + value.replace('"', '""') + '"'


def _map(columns: list[str]) -> str:
    """SQL for a MAP(VARCHAR, VARCHAR) of the non-empty columns."""
    if not columns:
        return "MAP {}::MAP(VARCHAR, VARCHAR)"
    entries = ", ".join(f"{{'k': {_quoted(c)}, 'v': {_identifier(c)}}}" for c in columns)
    # A column named like the lambda's parameter would hide it. SDMX IDs hold no space.
    present = """lambda "map entry": "map entry".v is not null and "map entry".v <> ''"""
    return f"map_from_entries(list_filter([{entries}], {present}))::MAP(VARCHAR, VARCHAR)"


def convert(csv_path: Path, structure: Structure, out_dir: Path, flow: Dataflow) -> int:
    """Convert SDMX-CSV to the four Parquet files; return the number of observations."""
    import duckdb

    out_dir.mkdir(parents=True, exist_ok=True)
    with open(csv_path, newline="") as f:
        header = next(csv.reader(f), [])
    present = set(header)
    dims = [d for d, _ in structure.dimensions]
    missing = [d for d in dims if d not in present]
    if missing or "TIME_PERIOD" not in present or "OBS_VALUE" not in present:
        raise ValueError(f"{flow.key}: SDMX-CSV does not match the structure (missing columns: {missing})")
    series_attributes = [a for a in structure.series_attributes if a in present]
    observation_attributes = [a for a in structure.observation_attributes if a in present]

    key = " || '.' || ".join(f"coalesce({_identifier(d)}, '')" for d in dims)
    con = duckdb.connect()
    try:
        con.execute(
            # Detection reads only the first rows and misses quotes that first appear later.
            f"""create view rows as select * from read_csv(
                {_quoted(str(csv_path))}, header = true, all_varchar = true, delim = ',', quote = '"', escape = '"'
            )"""
        )
        dataflow = _quoted(flow.key)
        invalid = con.execute(
            "select count(*), min(OBS_VALUE) from rows where OBS_VALUE is not null and try_cast(OBS_VALUE as double) is null"
        ).fetchone()
        if invalid[0]:
            raise ValueError(f"{flow.key}: {invalid[0]} values are not numeric (e.g. {invalid[1]!r})")

        def copy(sql: str, name: str) -> None:
            con.execute(f"copy ({sql}) to {_quoted(str(out_dir / name))} (format parquet, compression zstd)")

        copy(
            f"""select {dataflow} as dataflow, {key} as series_key, TIME_PERIOD as time_period,
                try_cast(OBS_VALUE as double) as value,
                {_map(observation_attributes)} as attributes
            from rows
            where try_cast(OBS_VALUE as double) is not null
            order by series_key, time_period""",
            "observations.parquet",
        )
        copy(
            f"""select {dataflow} as dataflow, {key} as series_key,
                any_value({_map(dims)}) as dimensions,
                any_value({_map(series_attributes)}) as attributes
            from rows
            group by all
            order by series_key""",
            "series.parquet",
        )
        con.execute("create table dims (position integer, dimension varchar, name varchar)")
        con.executemany(
            "insert into dims values (?, ?, ?)",
            [(i + 1, d, n) for i, (d, n) in enumerate(structure.dimensions)],
        )
        copy(f"select {dataflow} as dataflow, * from dims order by position", "dimensions.parquet")
        con.execute("create table names (dimension varchar, code varchar, name varchar)")
        names = [(d, c, n) for d, codes in structure.codes.items() for c, n in codes.items()]
        if names:  # DuckDB refuses an empty list.
            con.executemany("insert into names values (?, ?, ?)", names)
        used = " union ".join(f"select {_quoted(d)} as dimension, {_identifier(d)} as code from rows" for d in dims)
        copy(
            f"""select distinct {dataflow} as dataflow, u.dimension, u.code, n.name
            from ({used}) u left join names n using (dimension, code)
            where u.code is not null
            order by u.dimension, u.code""",
            "codes.parquet",
        )
        return con.execute(f"select count(*) from {_quoted(str(out_dir / 'observations.parquet'))}").fetchone()[0]
    finally:
        con.close()
