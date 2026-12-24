"""Response parsers: arXiv Atom/RSS, medRxiv JSON, Europe PMC JSON, JATS XML.

Ported with attribution from the verified USDI arXiv/medRxiv/Europe PMC track
(read-only source, branch ``exp-src/arxiv-pmc``):

    expansive_discovery/workstreams/arxiv_pmc/src/usdi_arxiv_pmc/parsers.py

arXiv Atom/RSS are parsed with the established ``feedparser`` library
(vendored workspace-locally at ``swe/usdi/sources/_vendor/`` per the
pyproject.toml dependency policy -- team-lead instruction) for tolerance to
malformed feeds; a stdlib ElementTree fallback is kept and exercised by the
offline tests.  medRxiv/EPMC JSON via stdlib ``json``; JATS XML via
ElementTree.  All parsers are deterministic pure functions over bytes.
"""

from __future__ import annotations

import re
import sys
import xml.etree.ElementTree as ET
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

_ARXIV_ID_RE = re.compile(
    r"^(?:(?P<archive>[a-z-]+(?:\.[A-Z]{2})?)/)?(?P<num>\d{4}\.\d{4,5}|\d{7})(?P<ver>v\d+)?$"
)
_DOI_RE = re.compile(r"10\.\d{4,9}/[^\s\"'<>]+")


def _vendor_syspath() -> str | None:
    """Expose the workspace-local vendor dir (feedparser) on sys.path.

    Plain ``sys.path`` handling only -- the engine boundary forbids dynamic
    import machinery (test_swe_import_boundary.py).
    """
    vendor = Path(__file__).resolve().parent / "_vendor"
    if vendor.is_dir() and str(vendor) not in sys.path:
        sys.path.insert(0, str(vendor))
        return str(vendor)
    return str(vendor) if vendor.is_dir() else None


def feedparser_available() -> bool:
    _vendor_syspath()
    try:
        import feedparser  # noqa: F401
    except ImportError:
        return False
    return True


def _feedparser_parse(xml_bytes: bytes):
    import feedparser

    return feedparser.parse(xml_bytes)


def _local(tag: str) -> str:
    return tag.rsplit("}", 1)[-1]


def _ns_el(el: ET.Element, local_name: str) -> ET.Element | None:
    for child in el:
        if _local(child.tag) == local_name:
            return child
    return None


def _ns_text(el: ET.Element, local_name: str) -> str | None:
    child = _ns_el(el, local_name)
    return " ".join(child.itertext()).strip() if child is not None else None


def parse_arxiv_id(raw: str) -> tuple[str, str | None]:
    """'1810.04805v2' -> ('1810.04805', 'v2'); 'hep-th/9901001v3' ->
    ('hep-th/9901001', 'v3').  None version when absent."""
    m = _ARXIV_ID_RE.match(raw.strip())
    if not m:
        raise ValueError(f"not an arXiv id: {raw!r}")
    archive = m.group("archive")
    num = m.group("num")
    ident = f"{archive}/{num}" if archive else num
    return ident, m.group("ver")


def extract_doi(text: str) -> str | None:
    m = _DOI_RE.search(text)
    return m.group(0).rstrip(".,);") if m else None


# ---------------------------------------------------------------------------
# arXiv Atom (export.arxiv.org/api/query)

@dataclass(frozen=True, slots=True)
class ArxivEntry:
    arxiv_id: str  # without version
    version: str  # latest version, e.g. "v2"
    title: str
    summary: str
    published: str
    updated: str
    authors: tuple[str, ...]
    doi: str | None
    abs_url: str
    pdf_url: str
    license: str | None
    categories: tuple[str, ...] = ()

    def public(self) -> dict[str, Any]:
        return {
            "arxiv_id": self.arxiv_id,
            "version": self.version,
            "title": self.title,
            "summary": self.summary,
            "published": self.published,
            "updated": self.updated,
            "authors": list(self.authors),
            "doi": self.doi,
            "abs_url": self.abs_url,
            "pdf_url": self.pdf_url,
            "license": self.license,
            "categories": list(self.categories),
        }


def _entry_from_feedparser(fe: Any) -> ArxivEntry | None:
    raw_id = str(fe.get("id") or "")
    try:
        arxiv_id, version = parse_arxiv_id(raw_id.split("/")[-1])
    except ValueError:
        return None
    authors = tuple(
        str(a.get("name", "")).strip()
        for a in (fe.get("authors") or [])
        if isinstance(a, dict) and str(a.get("name", "")).strip()
    )
    abs_url, pdf_url = "", ""
    for link in fe.get("links") or []:
        rel = link.get("rel") or ""
        href = link.get("href") or ""
        if rel == "alternate":
            abs_url = href
        elif rel == "related" and link.get("title") == "pdf":
            pdf_url = href
    doi_raw = str(fe.get("arxiv_doi") or "")
    doi = extract_doi(doi_raw)
    license_url = str(fe.get("arxiv_license") or "") or None
    if not license_url:
        for link in fe.get("links") or []:
            if link.get("rel") == "license":
                license_url = link.get("href")
    if not license_url:
        license_url = fe.get("license") or None
    categories = tuple(
        str(c.get("term") or "")
        for c in (fe.get("tags") or fe.get("categories") or [])
        if isinstance(c, dict)
    )
    return ArxivEntry(
        arxiv_id=arxiv_id,
        version=version,
        title=str(fe.get("title") or "").strip(),
        summary=str(fe.get("summary") or "").strip(),
        published=str(fe.get("published") or ""),
        updated=str(fe.get("updated") or ""),
        authors=authors,
        doi=doi,
        abs_url=abs_url or f"https://arxiv.org/abs/{arxiv_id}{version}",
        pdf_url=pdf_url or f"https://arxiv.org/pdf/{arxiv_id}{version}",
        license=license_url,
        categories=categories,
    )


def parse_atom_feedparser(xml_bytes: bytes) -> list[ArxivEntry]:
    parsed = _feedparser_parse(xml_bytes)
    entries: list[ArxivEntry] = []
    for fe in parsed.get("entries", []):
        entry = _entry_from_feedparser(fe)
        if entry is not None:
            entries.append(entry)
    return entries


def parse_atom_stdlib(xml_bytes: bytes) -> list[ArxivEntry]:
    """ElementTree fallback (kept for environments without the vendor dir)."""
    root = ET.fromstring(xml_bytes)
    entries: list[ArxivEntry] = []
    for entry in root.findall("{http://www.w3.org/2005/Atom}entry"):
        raw_id = _ns_text(entry, "id") or ""
        arxiv_id, version = parse_arxiv_id(raw_id.split("/")[-1])
        authors = tuple(
            " ".join(author.itertext()).strip()
            for author in entry.findall("{http://www.w3.org/2005/Atom}author")
            if " ".join(author.itertext()).strip()
        )
        abs_url = ""
        pdf_url = ""
        for link in entry.findall("{http://www.w3.org/2005/Atom}link"):
            rel = link.get("rel") or ""
            href = link.get("href") or ""
            if rel == "alternate":
                abs_url = href
            elif rel == "related" and link.get("title") == "pdf":
                pdf_url = href
        doi = None
        doi_el = _ns_el(entry, "doi")  # arxiv namespace
        if doi_el is not None:
            doi = extract_doi(" ".join(doi_el.itertext()))
        # license appears either as <arxiv:license> or as link rel="license"
        license_url = None
        license_el = _ns_el(entry, "license")
        if license_el is not None:
            license_url = " ".join(license_el.itertext()).strip() or license_el.get("href")
        if not license_url:
            for link in entry.findall("{http://www.w3.org/2005/Atom}link"):
                if link.get("rel") == "license":
                    license_url = link.get("href")
        categories = tuple(
            (c.get("term") or "")
            for c in entry.findall("{http://www.w3.org/2005/Atom}category")
        )
        entries.append(
            ArxivEntry(
                arxiv_id=arxiv_id,
                version=version,
                title=(_ns_text(entry, "title") or "").strip(),
                summary=(_ns_text(entry, "summary") or "").strip(),
                published=_ns_text(entry, "published") or "",
                updated=_ns_text(entry, "updated") or "",
                authors=authors,
                doi=doi,
                abs_url=abs_url or f"https://arxiv.org/abs/{arxiv_id}{version}",
                pdf_url=pdf_url or f"https://arxiv.org/pdf/{arxiv_id}{version}",
                license=license_url,
                categories=categories,
            )
        )
    return entries


def parse_atom(xml_bytes: bytes, backend_out: dict[str, Any] | None = None) -> list[ArxivEntry]:
    """feedparser primary; stdlib fallback when feedparser is unavailable or
    salvages nothing from a malformed feed."""
    if feedparser_available():
        parsed = _feedparser_parse(xml_bytes)
        entries = parse_atom_feedparser(xml_bytes)
        bozo = bool(parsed.get("bozo"))
        if entries:
            if backend_out is not None:
                backend_out.update({"backend": "feedparser", "bozo": bozo})
            return entries
        if bozo:
            # malformed feed: try the strict stdlib parser once more
            try:
                entries = parse_atom_stdlib(xml_bytes)
            except ET.ParseError:
                entries = []
            if entries:
                if backend_out is not None:
                    backend_out.update({"backend": "stdlib-after-bozo", "bozo": bozo})
                return entries
    entries = parse_atom_stdlib(xml_bytes)
    if backend_out is not None:
        backend_out.update({"backend": "stdlib", "bozo": None})
    return entries


@dataclass(frozen=True, slots=True)
class ArxivRssItem:
    arxiv_id: str
    version: str
    title: str
    link: str
    description: str
    published: str

    def public(self) -> dict[str, Any]:
        return {
            "arxiv_id": self.arxiv_id,
            "version": self.version,
            "title": self.title,
            "link": self.link,
            "description": self.description,
            "published": self.published,
        }


def _rss_item_from_feedparser(fe: Any) -> ArxivRssItem | None:
    raw = str(fe.get("link") or fe.get("guid") or "")
    try:
        arxiv_id, version = parse_arxiv_id(raw.split("/")[-1].split("?")[0])
    except ValueError:
        return None
    return ArxivRssItem(
        arxiv_id=arxiv_id,
        version=version,
        title=str(fe.get("title") or "").strip(),
        link=str(fe.get("link") or ""),
        description=str(fe.get("summary") or fe.get("description") or "").strip(),
        published=str(fe.get("published") or ""),
    )


def parse_arxiv_rss_feedparser(xml_bytes: bytes) -> list[ArxivRssItem]:
    parsed = _feedparser_parse(xml_bytes)
    items: list[ArxivRssItem] = []
    for fe in parsed.get("entries", []):
        item = _rss_item_from_feedparser(fe)
        if item is not None:
            items.append(item)
    return items


def parse_arxiv_rss_stdlib(xml_bytes: bytes) -> list[ArxivRssItem]:
    """Parse rss.arxiv.org/rss/{category} (RSS 2.0) with ElementTree."""
    root = ET.fromstring(xml_bytes)
    items: list[ArxivRssItem] = []
    for item in root.iter("item"):
        title = ""
        title_el = _ns_el(item, "title")
        if title_el is not None:
            title = " ".join(title_el.itertext()).strip()
        link = ""
        link_el = _ns_el(item, "link")
        if link_el is not None:
            link = " ".join(link_el.itertext()).strip()
        guid = ""
        guid_el = _ns_el(item, "guid")
        if guid_el is not None:
            guid = " ".join(guid_el.itertext()).strip()
        published = ""
        pub_el = _ns_el(item, "pubDate")
        if pub_el is not None:
            published = " ".join(pub_el.itertext()).strip()
        description = ""
        desc_el = _ns_el(item, "description")
        if desc_el is not None:
            description = " ".join(desc_el.itertext()).strip()
        raw = link or guid
        arxiv_id, version = parse_arxiv_id(raw.split("/")[-1].split("?")[0])
        items.append(
            ArxivRssItem(
                arxiv_id=arxiv_id,
                version=version,
                title=title,
                link=link,
                description=description,
                published=published,
            )
        )
    return items


def parse_arxiv_rss(xml_bytes: bytes, backend_out: dict[str, Any] | None = None) -> list[ArxivRssItem]:
    if feedparser_available():
        items = parse_arxiv_rss_feedparser(xml_bytes)
        if items:
            if backend_out is not None:
                backend_out.update({"backend": "feedparser", "bozo": None})
            return items
    items = parse_arxiv_rss_stdlib(xml_bytes)
    if backend_out is not None:
        backend_out.update({"backend": "stdlib", "bozo": None})
    return items


# ---------------------------------------------------------------------------
# medRxiv API (api.medrxiv.org)

@dataclass(frozen=True, slots=True)
class MedrxivVersion:
    doi: str
    version: str
    title: str
    date: str
    license: str | None
    abstract: str
    jatsxml: str | None
    pdf_url: str | None
    published: str | None  # journal publication DOI (version of record)
    raw: dict[str, Any] = field(default_factory=dict, repr=False)

    def public(self) -> dict[str, Any]:
        return {
            "doi": self.doi,
            "version": self.version,
            "title": self.title,
            "date": self.date,
            "license": self.license,
            "abstract": self.abstract,
            "jatsxml": self.jatsxml,
            "pdf_url": self.pdf_url,
            "published": self.published,
        }


def parse_medrxiv_details(json_bytes: bytes) -> list[MedrxivVersion]:
    """Parse api.medrxiv.org/details/medrxiv/{doi}.

    The API returns a JSON object with a ``collection`` list (all versions)
    or a single version object; both shapes are normalized to a list.
    """
    import json

    payload = json.loads(json_bytes)
    if isinstance(payload, list):
        collection = payload
    elif isinstance(payload, dict) and isinstance(payload.get("collection"), list):
        collection = payload["collection"]
    elif isinstance(payload, dict) and "doi" in payload:
        collection = [payload]
    else:
        raise ValueError(f"unexpected medRxiv details shape: {type(payload).__name__}")
    out: list[MedrxivVersion] = []
    for item in collection:
        if not isinstance(item, dict):
            continue
        doi = str(item.get("doi", "")).strip()
        if not doi:
            continue
        out.append(
            MedrxivVersion(
                doi=doi,
                version=str(item.get("version", "")),
                title=str(item.get("title", "")),
                date=str(item.get("date", "")),
                license=item.get("license"),
                abstract=str(item.get("abstract", "")),
                jatsxml=item.get("jatsxml"),
                pdf_url=item.get("pdf_url"),
                published=item.get("published"),
                raw=item,
            )
        )
    return out


def parse_medrxiv_pubs(json_bytes: bytes) -> list[dict[str, Any]]:
    """Parse api.biorxiv.org/pubs/medrxiv/{begin}/{end} (discovery listing).

    Pubs items use ``preprint_doi``/``preprint_title``; a normalized ``doi``
    key is added so callers can treat pubs and details records uniformly.
    """
    import json

    payload = json.loads(json_bytes)
    collection = payload.get("collection") if isinstance(payload, dict) else None
    if not isinstance(collection, list):
        raise ValueError(f"unexpected medRxiv pubs shape: {type(payload).__name__}")
    out: list[dict[str, Any]] = []
    for item in collection:
        if not isinstance(item, dict):
            continue
        normalized = dict(item)
        if not normalized.get("doi"):
            normalized["doi"] = normalized.get("preprint_doi", "")
        out.append(normalized)
    return out


# ---------------------------------------------------------------------------
# Europe PMC REST

@dataclass(frozen=True, slots=True)
class EpmcResult:
    pmcid: str
    pmid: str | None
    doi: str | None
    title: str
    license: str | None
    is_open_access: str | None
    in_pmc: str | None
    source: str | None
    raw: dict[str, Any] = field(default_factory=dict, repr=False)

    def public(self) -> dict[str, Any]:
        return {
            "pmcid": self.pmcid,
            "pmid": self.pmid,
            "doi": self.doi,
            "title": self.title,
            "license": self.license,
            "is_open_access": self.is_open_access,
            "in_pmc": self.in_pmc,
            "source": self.source,
        }


@dataclass(frozen=True, slots=True)
class EpmcSearchPage:
    """One Europe PMC REST search page (results plus page metadata)."""

    results: tuple[EpmcResult, ...]
    hit_count: int | None = None
    cursor_mark: str | None = None
    next_cursor_mark: str | None = None


def parse_epmc_search_page(json_bytes: bytes) -> EpmcSearchPage:
    import json

    try:
        payload = json.loads(json_bytes)
    except json.JSONDecodeError as error:
        raise ValueError(f"europe pmc search is not valid JSON: {error}") from error
    if not isinstance(payload, dict):
        raise ValueError("europe pmc search payload must be a JSON object")
    if "resultList" not in payload:
        result_list: Any = {}
    else:
        result_list = payload.get("resultList")
    if not isinstance(result_list, dict):
        raise ValueError("europe pmc search resultList must be a JSON object")
    hits = result_list.get("result", [])
    if hits is None:
        hits = []
    if isinstance(hits, dict):
        hits = [hits]
    if not isinstance(hits, list):
        raise ValueError("europe pmc search result must be a list or object")
    out: list[EpmcResult] = []
    for hit in hits:
        if not isinstance(hit, dict):
            continue
        out.append(
            EpmcResult(
                pmcid=str(hit.get("pmcid", "")).strip(),
                pmid=str(hit.get("pmid", "")).strip() or None,
                doi=hit.get("doi") or None,
                title=str(hit.get("title", "")),
                license=hit.get("license") or None,
                is_open_access=hit.get("isOpenAccess"),
                in_pmc=hit.get("inPMC"),
                source=hit.get("source"),
                raw=hit,
            )
        )
    hit_count = _optional_int(payload.get("hitCount"))
    request = payload.get("request")
    cursor_mark = None
    if isinstance(request, dict):
        raw_cursor = request.get("cursorMark")
        if raw_cursor is not None:
            cursor_mark = str(raw_cursor)
    next_cursor = payload.get("nextCursorMark")
    next_cursor_mark = str(next_cursor) if next_cursor not in (None, "") else None
    return EpmcSearchPage(
        results=tuple(out),
        hit_count=hit_count,
        cursor_mark=cursor_mark,
        next_cursor_mark=next_cursor_mark,
    )


def parse_epmc_search(json_bytes: bytes) -> list[EpmcResult]:
    return list(parse_epmc_search_page(json_bytes).results)


def _optional_int(value: Any) -> int | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def jats_license(xml_bytes: bytes) -> str | None:
    """License from JATS permissions (e.g. CC BY 4.0)."""
    root = ET.fromstring(xml_bytes)
    for el in root.iter():
        if _local(el.tag) == "license":
            text = " ".join(el.itertext()).strip()
            if text:
                return text
        if _local(el.tag) == "license-p":
            text = " ".join(el.itertext()).strip()
            if text:
                return text
    return None


def jats_ids(xml_bytes: bytes) -> dict[str, str]:
    """article-id map from JATS (pmc, pmid, doi)."""
    root = ET.fromstring(xml_bytes)
    out: dict[str, str] = {}
    for el in root.iter():
        if _local(el.tag) == "article-id":
            id_type = el.get("pub-id-type") or ""
            text = " ".join(el.itertext()).strip()
            if id_type and text:
                out[id_type] = text
    return out
