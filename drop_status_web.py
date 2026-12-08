#!/usr/bin/env python3
"""Protected web runner for updating Ahrefs metrics in Airtable Drop Status."""

from __future__ import annotations

import hmac
import json
import os
import re
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor, as_completed
from html.parser import HTMLParser
from pathlib import Path
from urllib.parse import quote, urlparse

import requests
from flask import Flask, Response, abort, jsonify, render_template, request, stream_with_context


ROOT = Path(__file__).resolve().parent
AIRTABLE_BASE_ID = os.environ.get("DROP_STATUS_AIRTABLE_BASE_ID", "appwWjm2yYVF7zCUV")
AIRTABLE_TABLE_ID = os.environ.get("DROP_STATUS_AIRTABLE_TABLE_ID", "tblR1iWy4L0uIqREg")
AIRTABLE_API_ROOT = "https://api.airtable.com/v0"
AHREFS_API_ROOT = "https://api.ahrefs.com/v3/site-explorer"
WAYBACK_CDX_URL = "https://web.archive.org/cdx/search/cdx"
REFPAGES_LIMIT = 12
WAYBACK_CDX_PAGE_SIZE = 5000
WAYBACK_MAX_CDX_ROWS = 150_000
WAYBACK_MAX_OTHER_SNAPSHOTS = 50
WAYBACK_FETCH_WORKERS = 4
BACKLINKS_1K_FIELD = "Backlinks 1k+"
INSTANT_STATUS_FIELD = "instantdomainsearch.com"
STATUS_FIELD = "Status"
WAYBACK_FIRST_YEAR_FIELD = "Wayback First Year"
WAYBACK_LAST_YEAR_FIELD = "Wayback Last Year"
WAYBACK_THEME_COUNT_FIELD = "Wayback Theme Count (est.)"
CASINO_ADULT_HISTORY_FIELD = "Casino/Adult History"
WAYBACK_STATUS_FIELD = "Wayback Status"
WAYBACK_EVIDENCE_FIELD = "Wayback Evidence"
AHREFS_SCOPE = "ahrefs"
WAYBACK_YEARS_SCOPE = "wayback_years"
WAYBACK_FIELDS = (
    WAYBACK_FIRST_YEAR_FIELD,
    WAYBACK_LAST_YEAR_FIELD,
    WAYBACK_THEME_COUNT_FIELD,
    CASINO_ADULT_HISTORY_FIELD,
    WAYBACK_STATUS_FIELD,
    WAYBACK_EVIDENCE_FIELD,
)
WAYBACK_YEARS_FIELDS = (WAYBACK_FIRST_YEAR_FIELD, WAYBACK_LAST_YEAR_FIELD)
AHREFS_SCOPE_FIELDS = (BACKLINKS_1K_FIELD,)
METRIC_FIELDS = (*AHREFS_SCOPE_FIELDS, *WAYBACK_FIELDS)
MAX_DOMAINS_PER_RUN = 100
TERMINAL_STATUSES = {"done", "partial", "error", "stopped"}
CASINO_TERMS = re.compile(
    r"\b(casino|casinos|cassino|cassinos|gambling|betting|sportsbook|bookmaker|poker|slots?|apostas?|apuestas)\b",
    re.IGNORECASE,
)
ADULT_TERMS = re.compile(
    r"\b(porn(?:o|ography)?|pornografia|xxx|adult|escort|camgirl|camshow|onlyfans)\b",
    re.IGNORECASE,
)
SEX_TERMS = re.compile(
    r"\b(sex|sexo|sexual|erotic|erotica|escort)\b",
    re.IGNORECASE,
)

WAYBACK_FIELD_DEFINITIONS = (
    {"name": WAYBACK_FIRST_YEAR_FIELD, "type": "number", "options": {"precision": 0}, "description": "Earliest year with an archived HTML capture for this domain; 0 means no captures."},
    {"name": WAYBACK_LAST_YEAR_FIELD, "type": "number", "options": {"precision": 0}, "description": "Latest year with an archived HTML capture for this domain; 0 means no captures."},
    {"name": WAYBACK_THEME_COUNT_FIELD, "type": "number", "options": {"precision": 0}, "description": "Count of sequential homepage theme periods inferred from casino/adult/sex keyword categories."},
    {"name": CASINO_ADULT_HISTORY_FIELD, "type": "singleLineText", "description": "Casino, Adult, and Sex findings (including combinations), Not found, Inconclusive, or No captures."},
    {"name": WAYBACK_STATUS_FIELD, "type": "singleLineText", "description": "Complete, Partial, or No captures; see Wayback Evidence for scope and failures."},
    {"name": WAYBACK_EVIDENCE_FIELD, "type": "multilineText", "description": "Wayback snapshot URLs and matched terms used as evidence."},
)


def load_local_env() -> None:
    env_path = ROOT / ".env"
    if not env_path.exists():
        return
    for raw_line in env_path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, value = line.partition("=")
        os.environ.setdefault(key.strip(), value.strip().strip("\"'"))


load_local_env()

app = Flask(
    __name__,
    static_folder="drop_status_static",
    static_url_path="/assets",
    template_folder="templates",
)
app.config["MAX_CONTENT_LENGTH"] = 4096

TASKS: dict[str, dict] = {}
TASKS_LOCK = threading.RLock()
RUN_LOCK = threading.Lock()
ACTIVE_TASK_ID: str | None = None


def normalize_domain(value: object) -> str:
    text = str(value or "").strip()
    if not text:
        return ""
    if "://" not in text:
        text = "https://" + text
    host = (urlparse(text).hostname or "").lower().rstrip(".")
    return host.removeprefix("www.")


def is_blank(value: object) -> bool:
    return value is None or (isinstance(value, str) and not value.strip())


class ArchivedPageParser(HTMLParser):
    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.parts = []
        self.skip_depth = 0

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag.lower() in {"script", "style", "noscript", "template"}:
            self.skip_depth += 1
        for name, value in attrs:
            if name.lower() in {"href", "title", "alt", "content"} and value:
                self.parts.append(value)

    def handle_endtag(self, tag: str) -> None:
        if tag.lower() in {"script", "style", "noscript", "template"} and self.skip_depth:
            self.skip_depth -= 1

    def handle_data(self, data: str) -> None:
        if not self.skip_depth and data.strip():
            self.parts.append(data)


def add_event(task: dict, event_type: str, payload: dict) -> None:
    event = (event_type, json.dumps(payload, ensure_ascii=True))
    with task["event_lock"]:
        task["events"].append(event)


def configuration_status() -> dict[str, bool]:
    return {
        "airtable": bool(os.environ.get("AIRTABLE_TOKEN", "").strip()),
        "ahrefs": bool(os.environ.get("AHREFS_API_KEY", "").strip()),
        "access_password": bool(
            os.environ.get("DROP_STATUS_USERNAME", "").strip()
            and os.environ.get("DROP_STATUS_PASSWORD", "")
        ),
    }


def require_same_origin() -> None:
    origin = request.headers.get("Origin")
    if origin and urlparse(origin).netloc != request.host:
        abort(403)


@app.before_request
def protect_application():
    if request.path == "/healthz":
        return None
    username = os.environ.get("DROP_STATUS_USERNAME", "").strip()
    password = os.environ.get("DROP_STATUS_PASSWORD", "")
    if not username or not password:
        if app.config.get("ALLOW_LOOPBACK_WITHOUT_AUTH") and request.remote_addr in {"127.0.0.1", "::1"}:
            return None
        return jsonify({"error": "Remote access is not configured."}), 503

    auth = request.authorization
    valid = bool(
        auth
        and hmac.compare_digest(auth.username or "", username)
        and hmac.compare_digest(auth.password or "", password)
    )
    if valid:
        return None

    response = Response("Authentication required", 401)
    response.headers["WWW-Authenticate"] = 'Basic realm="Drop Status"'
    return response


def request_json(
    session: requests.Session,
    method: str,
    url: str,
    *,
    headers: dict[str, str],
    params=None,
    payload=None,
    timeout: int = 30,
):
    for attempt in range(3):
        try:
            response = session.request(
                method,
                url,
                headers=headers,
                params=params,
                json=payload,
                timeout=timeout,
            )
        except (requests.Timeout, requests.ConnectionError):
            if attempt == 2:
                raise
            time.sleep(2**attempt)
            continue
        if response.status_code == 429 or response.status_code >= 500:
            if attempt < 2:
                retry_after = response.headers.get("Retry-After", "")
                try:
                    delay = min(max(float(retry_after), 1), 30) if retry_after else 2**attempt
                except ValueError:
                    delay = 2**attempt
                time.sleep(delay)
                continue
        response.raise_for_status()
        return response.json()
    raise RuntimeError("The API request could not be completed after retries.")


def fetch_pending_records(session: requests.Session, limit: int, scope: str) -> list[dict]:
    token = os.environ["AIRTABLE_TOKEN"].strip()
    url = f"{AIRTABLE_API_ROOT}/{AIRTABLE_BASE_ID}/{AIRTABLE_TABLE_ID}"
    headers = {"Authorization": f"Bearer {token}", "Accept": "application/json"}

    def query(metric_fields: tuple[str, ...], retry_partial_wayback: bool = False) -> list[dict]:
        blank_metrics = ",".join(f"LEN({{{field}}}&'')=0" for field in metric_fields)
        metric_filter = f"OR({blank_metrics},{{{WAYBACK_STATUS_FIELD}}}='Partial')" if retry_partial_wayback else f"OR({blank_metrics})"
        formula = f"AND({{Domain}}!='',LOWER({{{INSTANT_STATUS_FIELD}}}&'')='available',LEN({{{STATUS_FIELD}}}&'')=0,{metric_filter})"
        params = [
            ("pageSize", "100"),
            ("filterByFormula", formula),
            ("fields[]", "Domain"),
            ("fields[]", INSTANT_STATUS_FIELD),
            ("fields[]", STATUS_FIELD),
        ]
        params.extend(("fields[]", field) for field in metric_fields)
        records = []
        offset = None
        while len(records) < limit:
            page_params = list(params)
            if offset:
                page_params.append(("offset", offset))
            data = request_json(session, "GET", url, headers=headers, params=page_params)
            records.extend(data.get("records", []))
            offset = data.get("offset")
            if not offset:
                break
        return records[:limit]

    if scope == AHREFS_SCOPE:
        return query(AHREFS_SCOPE_FIELDS)
    if scope == WAYBACK_YEARS_SCOPE:
        return query(WAYBACK_FIELDS, retry_partial_wayback=True)
    else:
        raise ValueError(f"Unknown metric scope: {scope}")


def fetch_qualifying_refpages(session: requests.Session, domain: str) -> int:
    key = os.environ["AHREFS_API_KEY"].strip()
    where = {
        "and": [
            {"field": "traffic_domain", "is": ["gte", 1000]},
            {"field": "is_lost", "is": ["eq", False]},
        ]
    }
    params = {
        "target": domain,
        "mode": "subdomains",
        "history": "live",
        "aggregation": "1_per_domain",
        "limit": REFPAGES_LIMIT,
        "select": "url_from",
        "where": json.dumps(where, separators=(",", ":")),
        "output": "json",
    }
    data = request_json(
        session,
        "GET",
        f"{AHREFS_API_ROOT}/all-backlinks",
        headers={"Authorization": f"Bearer {key}", "Accept": "application/json"},
        params=params,
    )
    rows = data.get("backlinks", [])
    if len(rows) >= REFPAGES_LIMIT:
        raise RuntimeError(
            f"At least {REFPAGES_LIMIT} matching referring pages; count may be capped, so Backlinks was not changed."
        )
    return len(rows)


def wayback_snapshot_url(row: dict) -> str:
    original = quote(row["original"], safe=":/?=&%")
    return f"https://web.archive.org/web/{row['timestamp']}id_/{original}"


def is_homepage_capture(row: dict, domain: str) -> bool:
    parsed = urlparse(row.get("original", ""))
    host = normalize_domain(parsed.hostname or "")
    path = (parsed.path or "/").rstrip("/") or "/"
    return host == domain and path == "/"


def select_evenly(rows: list[dict], limit: int) -> list[dict]:
    if len(rows) <= limit:
        return rows
    if limit <= 1:
        return rows[-limit:]
    indexes = {round(index * (len(rows) - 1) / (limit - 1)) for index in range(limit)}
    return [rows[index] for index in sorted(indexes)]


def fetch_archived_html(session: requests.Session, url: str) -> str:
    max_bytes = 2_000_000
    for attempt in range(3):
        try:
            with session.get(url, headers={"Accept": "text/html"}, stream=True, timeout=30) as response:
                if (response.status_code == 429 or response.status_code >= 500) and attempt < 2:
                    time.sleep(2**attempt)
                    continue
                response.raise_for_status()
                chunks = []
                size = 0
                for chunk in response.iter_content(chunk_size=64_000):
                    if not chunk:
                        continue
                    remaining = max_bytes - size
                    chunks.append(chunk[:remaining])
                    size += min(len(chunk), remaining)
                    if size >= max_bytes:
                        break
                return b"".join(chunks).decode("utf-8", errors="replace")
        except (requests.Timeout, requests.ConnectionError):
            if attempt == 2:
                raise
            time.sleep(2**attempt)
    raise RuntimeError("The archived snapshot could not be fetched after retries.")


def fetch_wayback_years(session: requests.Session, domain: str) -> tuple[dict, str | None]:
    headers = ["timestamp", "statuscode", "mimetype"]
    data = request_json(
        session,
        "GET",
        WAYBACK_CDX_URL,
        headers={"Accept": "application/json"},
        params=[
            ("url", domain),
            ("matchType", "domain"),
            ("output", "json"),
            ("fl", ",".join(headers)),
            ("filter", "statuscode:200"),
            ("filter", "mimetype:text/html"),
            ("limit", str(WAYBACK_MAX_CDX_ROWS + 1)),
        ],
        timeout=90,
    )

    rows = []
    if isinstance(data, list) and data and isinstance(data[0], list):
        rows = [dict(zip(data[0], row)) for row in data[1:] if isinstance(row, list)]
    rows = [
        row for row in rows
        if row.get("timestamp") and row.get("statuscode") == "200" and row.get("mimetype") == "text/html"
    ]
    if not rows:
        return {WAYBACK_FIRST_YEAR_FIELD: 0, WAYBACK_LAST_YEAR_FIELD: 0}, None

    rows.sort(key=lambda row: row["timestamp"])
    first_year = int(rows[0]["timestamp"][:4])
    latest_record = rows[-1]
    if len(rows) > WAYBACK_MAX_CDX_ROWS:
        try:
            latest_data = request_json(
                session,
                "GET",
                WAYBACK_CDX_URL,
                headers={"Accept": "application/json"},
                params=[
                    ("url", domain),
                    ("matchType", "domain"),
                    ("output", "json"),
                    ("fl", ",".join(headers)),
                    ("filter", "statuscode:200"),
                    ("filter", "mimetype:text/html"),
                    ("sort", "reverse"),
                    ("limit", "1"),
                ],
                timeout=90,
            )
            if len(latest_data) <= 1 or not isinstance(latest_data[1], list):
                raise RuntimeError("The reverse-sorted CDX query returned no latest capture.")
            latest_record = dict(zip(latest_data[0], latest_data[1]))
            if not latest_record.get("timestamp"):
                raise RuntimeError("The latest CDX capture has no timestamp.")
        except Exception as error:
            return {WAYBACK_FIRST_YEAR_FIELD: first_year, WAYBACK_LAST_YEAR_FIELD: None}, safe_error(error)

    return {
        WAYBACK_FIRST_YEAR_FIELD: first_year,
        WAYBACK_LAST_YEAR_FIELD: int(latest_record["timestamp"][:4]),
    }, None


def fetch_wayback_report(
    session: requests.Session,
    domain: str,
    should_stop=lambda: False,
) -> dict:
    headers = ["timestamp", "original", "mimetype", "statuscode", "digest"]
    base_params = [
        ("url", domain),
        ("matchType", "domain"),
        ("output", "json"),
        ("fl", ",".join(headers)),
        ("filter", "statuscode:200"),
        ("filter", "mimetype:text/html"),
        ("limit", str(WAYBACK_CDX_PAGE_SIZE)),
        ("showResumeKey", "true"),
    ]
    records = []
    cdx_pages = 0
    cdx_capped = False
    pagination_error = ""
    resume_key = None
    seen_resume_keys = set()
    while len(records) < WAYBACK_MAX_CDX_ROWS:
        if should_stop():
            cdx_capped = True
            pagination_error = "Scan stopped by user."
            break
        params = list(base_params)
        if resume_key:
            params.append(("resumeKey", resume_key))
        try:
            data = request_json(
                session,
                "GET",
                WAYBACK_CDX_URL,
                headers={"Accept": "application/json"},
                params=params,
                timeout=90,
            )
        except Exception as error:
            if not records:
                raise
            cdx_capped = True
            pagination_error = safe_error(error)
            break

        cdx_pages += 1
        if not isinstance(data, list) or not data or not isinstance(data[0], list):
            if not records:
                raise RuntimeError("Wayback CDX returned an invalid JSON page.")
            cdx_capped = True
            pagination_error = "Wayback CDX returned an invalid JSON page."
            break

        cdx_headers = data[0]
        next_resume_key = None
        for row in data[1:]:
            if not isinstance(row, list):
                continue
            if len(row) == 1 and isinstance(row[0], str):
                next_resume_key = row[0]
                break
            records.append(dict(zip(cdx_headers, row)))
        if not next_resume_key:
            break
        if next_resume_key in seen_resume_keys:
            cdx_capped = True
            pagination_error = "Wayback CDX repeated a resume key; remaining pages were not read."
            break
        if len(records) >= WAYBACK_MAX_CDX_ROWS:
            cdx_capped = True
            break
        seen_resume_keys.add(next_resume_key)
        resume_key = next_resume_key

    records = [
        row for row in records
        if row.get("timestamp") and row.get("original")
        and row.get("statuscode") == "200" and row.get("mimetype") == "text/html"
    ]
    records.sort(key=lambda row: row["timestamp"])

    if not records:
        return {
            WAYBACK_FIRST_YEAR_FIELD: 0,
            WAYBACK_LAST_YEAR_FIELD: 0,
            WAYBACK_THEME_COUNT_FIELD: 0,
            CASINO_ADULT_HISTORY_FIELD: "No captures",
            WAYBACK_STATUS_FIELD: "No captures",
            WAYBACK_EVIDENCE_FIELD: "No archived HTML captures were returned by Wayback CDX.",
        }

    latest_record = records[-1]
    latest_lookup_error = ""
    if cdx_capped and not should_stop():
        try:
            latest_data = request_json(
                session,
                "GET",
                WAYBACK_CDX_URL,
                headers={"Accept": "application/json"},
                params=[
                    ("url", domain),
                    ("matchType", "domain"),
                    ("output", "json"),
                    ("fl", ",".join(headers)),
                    ("filter", "statuscode:200"),
                    ("filter", "mimetype:text/html"),
                    ("sort", "reverse"),
                    ("limit", "1"),
                ],
                timeout=90,
            )
            if len(latest_data) > 1 and isinstance(latest_data[1], list):
                latest_record = dict(zip(latest_data[0], latest_data[1]))
            else:
                latest_lookup_error = "The reverse-sorted CDX query returned no latest capture."
        except Exception as error:
            latest_lookup_error = safe_error(error)

    unique_snapshots = {}
    scan_records = records + ([latest_record] if latest_record not in records else [])
    for row in scan_records:
        key = row.get("digest") or f"{row['original']}|{row['timestamp']}"
        unique_snapshots.setdefault(key, row)
    homepage_snapshots = sorted(
        (row for row in scan_records if is_homepage_capture(row, domain)),
        key=lambda row: row["timestamp"],
    )
    all_unique_snapshots = list(unique_snapshots.values())
    home_keys = {
        row.get("digest") or f"{row['original']}|{row['timestamp']}"
        for row in homepage_snapshots
    }
    sampled_homepages = homepage_snapshots
    sampled_homepage_snapshots = {}
    for row in sampled_homepages:
        key = row.get("digest") or f"{row['original']}|{row['timestamp']}"
        sampled_homepage_snapshots.setdefault(key, row)
    other_snapshots = [row for key, row in unique_snapshots.items() if key not in home_keys]
    sampled_other = select_evenly(other_snapshots, WAYBACK_MAX_OTHER_SNAPSHOTS)
    sampled_snapshots = sorted(
        list(sampled_homepage_snapshots.values()) + sampled_other,
        key=lambda row: row["timestamp"],
    )
    partial = (
        cdx_capped
        or bool(latest_lookup_error)
        or len(sampled_snapshots) < len(all_unique_snapshots)
    )
    scan_errors = 0
    homepage_categories = {}
    evidence = [
        f"CDX HTML captures read: {len(records)} across {cdx_pages} page(s)" + (" (index cap reached)" if cdx_capped else ""),
        f"Unique content snapshots scanned: {len(sampled_snapshots)}/{len(all_unique_snapshots)}",
        f"Homepage captures classified: {len(sampled_homepages)}",
        f"Non-homepage unique snapshots scanned: {len(sampled_other)}/{len(other_snapshots)}",
        f"First capture: {records[0]['timestamp'][:4]} {wayback_snapshot_url(records[0])}",
    ]
    if not cdx_capped or not latest_lookup_error:
        evidence.append(f"Last capture: {latest_record['timestamp'][:4]} {wayback_snapshot_url(latest_record)}")
    else:
        evidence.append("Last capture year is unknown because the index cap was reached and the latest-capture lookup failed.")
    if latest_lookup_error:
        evidence.append(f"Latest capture lookup unavailable: {latest_lookup_error}")
    if pagination_error:
        evidence.append(f"CDX pagination stopped early: {pagination_error}")
    casino_matches = []
    adult_matches = []
    sex_matches = []

    def fetch_snapshot(row: dict) -> tuple[dict, str | None, Exception | None]:
        archive_url = wayback_snapshot_url(row)
        try:
            with requests.Session() as snapshot_session:
                source = fetch_archived_html(snapshot_session, archive_url)
            parser = ArchivedPageParser()
            parser.feed(source)
            corpus = " ".join(parser.parts)[:1_000_000]
            return row, corpus, None
        except Exception as error:
            return row, None, error

    futures = {}
    stop_requested = False
    with ThreadPoolExecutor(max_workers=WAYBACK_FETCH_WORKERS) as executor:
        futures = {executor.submit(fetch_snapshot, row): row for row in sampled_snapshots}
        for future in as_completed(futures):
            if should_stop():
                stop_requested = True
                for pending in futures:
                    pending.cancel()
                break
            row, corpus, fetch_error = future.result()
            archive_url = wayback_snapshot_url(row)
            if fetch_error:
                if is_wayback_unavailable(fetch_error):
                    for pending in futures:
                        pending.cancel()
                    raise fetch_error
                scan_errors += 1
                partial = True
                if scan_errors <= 5:
                    evidence.append(f"Snapshot unavailable: {row['timestamp']} {archive_url} ({safe_error(fetch_error)})")
                continue

            casino_terms = {match.group(0).lower() for match in CASINO_TERMS.finditer(corpus)}
            adult_terms = {match.group(0).lower() for match in ADULT_TERMS.finditer(corpus)}
            sex_terms = {match.group(0).lower() for match in SEX_TERMS.finditer(corpus)}
            for found, category, matches in (
                (casino_terms, "Casino", casino_matches),
                (adult_terms, "Adult", adult_matches),
                (sex_terms, "Sex", sex_matches),
            ):
                for term in sorted(found):
                    item = (term, row["timestamp"], archive_url)
                    if item not in matches:
                        matches.append(item)
                        evidence.append(f"{category} term '{term}' in {row['timestamp']} {archive_url}")
                    if len(matches) >= 20:
                        break
            snapshot_key = row.get("digest") or f"{row['original']}|{row['timestamp']}"
            if snapshot_key in home_keys:
                categories = [
                    category
                    for category, terms in (
                        ("Casino", casino_terms),
                        ("Adult", adult_terms),
                        ("Sex", sex_terms),
                    )
                    if terms
                ]
                homepage_categories[snapshot_key] = " + ".join(categories) if categories else "Other"

    if stop_requested:
        partial = True
        evidence.append("Snapshot scan stopped by user; unscanned captures were not classified.")

    if scan_errors:
        evidence.append(f"Snapshot fetch errors: {scan_errors}")
    if not casino_matches and not adult_matches and not sex_matches:
        evidence.append("No casino/adult/sex terms found in the scanned snapshots.")

    classified_homepages = []
    for row in sampled_homepages:
        key = row.get("digest") or f"{row['original']}|{row['timestamp']}"
        if key in homepage_categories:
            classified_homepages.append((key, row, homepage_categories[key]))
    theme_periods = [
        current
        for index, current in enumerate(classified_homepages)
        if index == 0 or classified_homepages[index - 1][2] != current[2]
    ]
    for period_index, current in enumerate(theme_periods):
        next_period = theme_periods[period_index + 1] if period_index + 1 < len(theme_periods) else None
        evidence.append(
            f"Homepage theme period {period_index + 1}: {current[2]} "
            f"from {current[1]['timestamp'][:4]}"
            + (f" until {next_period[1]['timestamp'][:4]}" if next_period else "")
        )

    found_categories = [
        category
        for category, matches in (
            ("Casino", casino_matches),
            ("Adult", adult_matches),
            ("Sex", sex_matches),
        )
        if matches
    ]
    if found_categories:
        casino_adult_status = f"{' + '.join(found_categories)} found"
    else:
        casino_adult_status = "Inconclusive" if partial else "Not found"

    return {
        WAYBACK_FIRST_YEAR_FIELD: int(records[0]["timestamp"][:4]),
        WAYBACK_LAST_YEAR_FIELD: (
            None if cdx_capped and latest_lookup_error else int(latest_record["timestamp"][:4])
        ),
        WAYBACK_THEME_COUNT_FIELD: len(theme_periods),
        CASINO_ADULT_HISTORY_FIELD: casino_adult_status,
        WAYBACK_STATUS_FIELD: "Partial" if partial else "Complete",
        WAYBACK_EVIDENCE_FIELD: "\n".join(evidence)[:20_000],
    }


def write_updates(session: requests.Session, updates: list[dict]) -> None:
    token = os.environ["AIRTABLE_TOKEN"].strip()
    url = f"{AIRTABLE_API_ROOT}/{AIRTABLE_BASE_ID}/{AIRTABLE_TABLE_ID}"
    headers = {
        "Authorization": f"Bearer {token}",
        "Accept": "application/json",
        "Content-Type": "application/json",
    }
    for start in range(0, len(updates), 10):
        batch = updates[start : start + 10]
        request_json(
            session,
            "PATCH",
            url,
            headers=headers,
            payload={"records": batch},
            timeout=30,
        )
        time.sleep(0.22)


def cleanup_tasks() -> None:
    cutoff = time.time() - 1800
    with TASKS_LOCK:
        for task_id in list(TASKS):
            task = TASKS[task_id]
            if task["status"] in TERMINAL_STATUSES and task["created"] < cutoff:
                TASKS.pop(task_id, None)


def safe_error(error: Exception) -> str:
    response = getattr(error, "response", None)
    if response is not None:
        if is_wayback_unavailable(error):
            return "Wayback is temporarily unavailable (HTTP 503); try again later."
        return f"HTTP {response.status_code}: {response.text[:240]}"
    return str(error)[:240]


def is_wayback_unavailable(error: Exception) -> bool:
    response = getattr(error, "response", None)
    response_url = (getattr(response, "url", "") or "") if response is not None else ""
    return bool(
        response is not None
        and response.status_code == 503
        and urlparse(response_url).hostname == "web.archive.org"
    )


def run_job(task_id: str, max_domains: int, apply_updates: bool, scope: str) -> None:
    global ACTIVE_TASK_ID
    task = TASKS[task_id]
    session = requests.Session()
    queued_updates = []
    counts = {"updated": 0, "previewed": 0, "errors": 0, "partial": 0}
    ahrefs_cache: dict[str, tuple[int | None, str | None]] = {}

    def flush_updates() -> None:
        if not queued_updates:
            return
        pending = list(queued_updates)
        queued_updates.clear()
        try:
            write_updates(session, pending)
            counts["updated"] += len(pending)
            add_event(task, "log", {"message": f"Saved {len(pending)} Airtable records."})
        except Exception as error:
            counts["errors"] += len(pending)
            add_event(task, "log", {"message": f"Airtable write failed: {safe_error(error)}"})
        add_event(task, "counts", {"total": task["total"], **counts, "processed": task["processed"]})

    try:
        task["status"] = "loading"
        add_event(task, "status", {"status": "loading"})
        scope_label = "Ahrefs metrics" if scope == AHREFS_SCOPE else "Wayback checks"
        add_event(task, "log", {"message": f"Reading up to {max_domains} eligible records for {scope_label}."})
        records = fetch_pending_records(session, max_domains, scope)
        task["total"] = len(records)
        add_event(task, "counts", {"total": len(records), **counts})

        if not records:
            task["status"] = "done"
            add_event(task, "log", {"message": f"No records with blank {scope_label} fields and instantdomainsearch.com=available were found."})
            return

        task["status"] = "running"
        add_event(task, "status", {"status": "running"})
        for index, record in enumerate(records, start=1):
            if task["stop"]:
                break

            fields = record.get("fields", {})
            domain = normalize_domain(fields.get("Domain"))
            updates = {}
            metrics = {field: fields.get(field) for field in METRIC_FIELDS}
            result = {"domain": domain, "metrics": metrics}
            issues = []
            wayback_unavailable = False

            if str(fields.get(INSTANT_STATUS_FIELD) or "").strip().casefold() != "available":
                result["metrics"] = {}
                issues.append("Skipped because instantdomainsearch.com status is not available")
            elif not is_blank(fields.get(STATUS_FIELD)):
                result["metrics"] = {}
                issues.append("Skipped because Status is not blank")
            elif not domain:
                issues.append("Missing or invalid domain")
            else:
                fetchers = (
                    {
                        BACKLINKS_1K_FIELD: fetch_qualifying_refpages,
                    }
                    if scope == AHREFS_SCOPE
                    else {}
                )
                for field, fetcher in fetchers.items():
                    if not is_blank(fields.get(field)):
                        continue
                    if domain not in ahrefs_cache:
                        try:
                            ahrefs_cache[domain] = (fetcher(session, domain), None)
                        except Exception as error:
                            ahrefs_cache[domain] = (None, safe_error(error))
                        time.sleep(0.15)
                    value, fetch_error = ahrefs_cache[domain]
                    if fetch_error:
                        issues.append(f"{field}: {fetch_error}")
                    else:
                        updates[field] = value
                        metrics[field] = value

                retry_partial_wayback = (
                    scope == WAYBACK_YEARS_SCOPE
                    and fields.get(WAYBACK_STATUS_FIELD) == "Partial"
                )
                wayback_fields_missing = [
                    field for field in WAYBACK_FIELDS
                    if retry_partial_wayback or is_blank(fields.get(field))
                ]
                if scope == WAYBACK_YEARS_SCOPE and wayback_fields_missing:
                    try:
                        wayback_metrics = fetch_wayback_report(
                            session,
                            domain,
                            should_stop=lambda: task["stop"],
                        )
                        for field in wayback_fields_missing:
                            value = wayback_metrics.get(field)
                            if value is not None:
                                updates[field] = value
                                metrics[field] = value
                    except Exception as error:
                        issues.append(f"Wayback checks: {safe_error(error)}")
                        wayback_unavailable = is_wayback_unavailable(error)

            if updates:
                if apply_updates:
                    queued_updates.append({"id": record["id"], "fields": updates})
                    if len(queued_updates) >= 10:
                        flush_updates()
                else:
                    counts["previewed"] += 1
            if issues:
                counts["errors"] += 1
                if any(f"At least {REFPAGES_LIMIT} matching referring pages" in issue for issue in issues):
                    counts["partial"] += 1

            add_event(task, "result", {
                **result,
                "index": index,
                "total": len(records),
                "mode": "applied" if apply_updates and updates else "preview",
                "issues": issues,
            })
            task["processed"] = index
            add_event(task, "counts", {"total": len(records), **counts, "processed": index})
            if wayback_unavailable:
                add_event(task, "log", {
                    "message": "Wayback is temporarily unavailable; remaining domains were skipped to avoid repeated failed requests."
                })
                break

        flush_updates()
        if task["stop"]:
            task["status"] = "stopped"
        elif counts["errors"]:
            task["status"] = "partial"
        else:
            task["status"] = "done"
        summary = (
            f"Finished {task['processed']}/{task['total']} domains; "
            f"updated {counts['updated']} records; errors {counts['errors']}."
            if apply_updates
            else f"Preview finished for {task['processed']}/{task['total']} domains; no Airtable records were changed."
        )
        add_event(task, "log", {"message": summary})
    except Exception as error:
        task["status"] = "error"
        add_event(task, "error", {"message": safe_error(error)})
    finally:
        try:
            session.close()
        finally:
            try:
                add_event(task, "status", {"status": task["status"]})
            finally:
                with RUN_LOCK:
                    if ACTIVE_TASK_ID == task_id:
                        ACTIVE_TASK_ID = None


@app.get("/")
def index():
    return render_template("drop_status.html", max_domains=MAX_DOMAINS_PER_RUN)


@app.get("/api/health")
def health():
    return jsonify({"configured": configuration_status(), "max_domains": MAX_DOMAINS_PER_RUN})


@app.get("/healthz")
def healthz():
    return "ok", 200, {"Cache-Control": "no-store"}


@app.post("/api/run")
def start_run():
    global ACTIVE_TASK_ID
    require_same_origin()
    data = request.get_json(silent=True) or {}
    scope = data.get("scope")
    if scope not in {AHREFS_SCOPE, WAYBACK_YEARS_SCOPE}:
        return jsonify({"error": "Choose Ahrefs metrics or Wayback years."}), 400
    configured = configuration_status()
    if not configured["airtable"]:
        return jsonify({"error": "AIRTABLE_TOKEN must be configured on the server."}), 503
    if scope == AHREFS_SCOPE and not configured["ahrefs"]:
        return jsonify({"error": "AHREFS_API_KEY must be configured for Ahrefs metrics."}), 503

    try:
        max_domains = int(data.get("max_domains", 100))
    except (TypeError, ValueError):
        return jsonify({"error": "Choose a valid domain limit."}), 400
    if not 1 <= max_domains <= MAX_DOMAINS_PER_RUN:
        return jsonify({"error": f"The domain limit must be between 1 and {MAX_DOMAINS_PER_RUN}."}), 400

    apply_updates = data.get("apply") is True
    cleanup_tasks()
    with RUN_LOCK:
        if ACTIVE_TASK_ID:
            active_task = TASKS.get(ACTIVE_TASK_ID)
            if active_task and active_task["status"] not in TERMINAL_STATUSES:
                return jsonify({
                    "error": (
                        f"A run is already in progress ({active_task['status']}, "
                        f"{active_task['processed']}/{active_task['total']} domains)."
                    )
                }), 409
            ACTIVE_TASK_ID = None
        task_id = uuid.uuid4().hex[:12]
        task = {
            "status": "queued",
            "processed": 0,
            "total": 0,
            "stop": False,
            "created": time.time(),
            "events": [],
            "event_lock": threading.Lock(),
            "scope": scope,
        }
        TASKS[task_id] = task
        ACTIVE_TASK_ID = task_id
        worker = threading.Thread(target=run_job, args=(task_id, max_domains, apply_updates, scope), daemon=True)
        worker.start()
    return jsonify({"task_id": task_id, "apply": apply_updates, "scope": scope})


@app.post("/api/stop/<task_id>")
def stop_run(task_id: str):
    require_same_origin()
    task = TASKS.get(task_id)
    if not task:
        return jsonify({"error": "Run not found."}), 404
    if task["status"] in TERMINAL_STATUSES:
        return jsonify({"error": "Run has already finished."}), 409
    task["stop"] = True
    return jsonify({"ok": True})


@app.get("/api/events/<task_id>")
def stream_events(task_id: str):
    task = TASKS.get(task_id)
    if not task:
        return jsonify({"error": "Run not found."}), 404

    @stream_with_context
    def stream():
        cursor = 0
        while True:
            with task["event_lock"]:
                pending = task["events"][cursor:]
                cursor = len(task["events"])
            for event_type, payload in pending:
                yield f"event: {event_type}\ndata: {payload}\n\n"
            if task["status"] in TERMINAL_STATUSES and cursor >= len(task["events"]):
                yield "event: done\ndata: {}\n\n"
                return
            yield ": keep-alive\n\n"
            time.sleep(0.4)

    return Response(
        stream(),
        mimetype="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


if __name__ == "__main__":
    app.config["ALLOW_LOOPBACK_WITHOUT_AUTH"] = True
    app.run(host="127.0.0.1", port=int(os.environ.get("PORT", "5050")), debug=False, threaded=True)