#!/usr/bin/env python3
"""Check Airtable donor domains on Instant and Netim without moving records."""

from __future__ import annotations

import argparse
import os
import time
from pathlib import Path

import requests
from pyairtable import Api
from playwright.sync_api import sync_playwright
import tldextract

from instant_bulk_to_sheets import InstantAccessError, scrape_batch_statuses as scrape_instant_batch
from netim_bulk_to_sheets import (
    NetimAccessError,
    NetimRateLimitError,
    scrape_batch_statuses as scrape_netim_batch,
)


BASE_DIR = Path(__file__).resolve().parent
ENV_FILES = (BASE_DIR.parent / ".env", BASE_DIR / ".env")
INSTANT_MCP_URL = "https://mcp.instantdomainsearch.com/mcp"
INSTANT_MCP_PROTOCOL_VERSION = "2025-03-26"
PUBLIC_SUFFIX_EXTRACTOR = tldextract.TLDExtract(suffix_list_urls=())
INSTANT_MAX_BULK_DOMAINS = 500
SETTINGS = {
    "base_id": "appwWjm2yYVF7zCUV",
    "table_id": "tblR1iWy4L0uIqREg",
    "field_domain": "Domain",
    "field_rdap": "RDAP",
    "field_instant": "instantdomainsearch.com",
    "field_netim": "Netim",
    "field_netim_price": "Netim Price",
    "instant_batch_size": 500,
    "netim_batch_size": 100,
    "pause_between_batches_sec": 120,
    "rate_limit_pause_sec": 900,
    "max_batch_attempts": 3,
    "instant_timeout_sec": 60,
    "netim_timeout_sec": 45,
    "headless": True,
}


class InstantNoResultsError(RuntimeError):
    pass


def validate_instant_batch_size(size: int) -> int:
    if not 1 <= size <= 5000:
        raise ValueError("INSTANT_BATCH_SIZE must be an integer from 1 to 5000")
    return size


def configured_instant_batch_size() -> int:
    raw_value = os.environ.get("INSTANT_BATCH_SIZE")
    if raw_value is None:
        return validate_instant_batch_size(SETTINGS["instant_batch_size"])
    try:
        size = int(raw_value)
    except ValueError as error:
        raise ValueError("INSTANT_BATCH_SIZE must be an integer from 1 to 5000") from error
    requested_size = validate_instant_batch_size(size)
    if requested_size > INSTANT_MAX_BULK_DOMAINS:
        print(
            f"INSTANT_BATCH_SIZE={requested_size} exceeds the current Instant session limit; "
            f"using {INSTANT_MAX_BULK_DOMAINS} domains per batch.",
            flush=True,
        )
    return min(requested_size, INSTANT_MAX_BULK_DOMAINS)


def configured_instant_headless() -> bool:
    raw_value = os.environ.get("INSTANT_HEADLESS")
    if raw_value is None:
        return bool(SETTINGS["headless"])
    normalized = raw_value.strip().lower()
    if normalized in {"1", "true", "yes", "on"}:
        return True
    if normalized in {"0", "false", "no", "off"}:
        return False
    raise ValueError("INSTANT_HEADLESS must be a boolean value")


def load_local_env() -> None:
    for env_file in ENV_FILES:
        if not env_file.exists():
            continue
        for raw_line in env_file.read_text(encoding="utf-8").splitlines():
            line = raw_line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, _, value = line.partition("=")
            key = key.strip()
            value = value.strip().strip('"').strip("'")
            if key and value:
                os.environ.setdefault(key, value)


def normalize_domain(value: object) -> str:
    text = str(value or "").strip().lower()
    if text.startswith(("http://", "https://")):
        text = text.split("://", 1)[1]
    return text.split("/")[0].strip(".")


def chunks(items: list, size: int) -> list[list]:
    return [items[index : index + size] for index in range(0, len(items), size)]


def update_airtable(table, updates: list[dict]) -> None:
    for batch in chunks(updates, 10):
        table.batch_update(batch, typecast=True)
        time.sleep(0.22)


def save_statuses(table, records: list[dict], field_name: str, statuses: dict[str, str]) -> int:
    updates = []
    for record in records:
        domain = normalize_domain(record.get("fields", {}).get(SETTINGS["field_domain"]))
        status = statuses.get(domain)
        if status:
            updates.append({"id": record["id"], "fields": {field_name: status}})
    update_airtable(table, updates)
    return len(updates)


def save_prices(table, records: list[dict], prices: dict[str, float]) -> int:
    updates = []
    price_field = SETTINGS["field_netim_price"]
    for record in records:
        fields = record.get("fields", {})
        domain = normalize_domain(fields.get(SETTINGS["field_domain"]))
        if not str(fields.get(price_field, "") or "").strip() and domain in prices:
            updates.append({"id": record["id"], "fields": {price_field: prices[domain]}})
    update_airtable(table, updates)
    return len(updates)


def select_netim_records(records: list[dict], mode: str) -> list[dict]:
    domain_field = SETTINGS["field_domain"]
    netim_field = SETTINGS["field_netim"]
    if mode == "rdap_need_to_check_netim":
        return [
            record
            for record in records
            if normalize_domain(record.get("fields", {}).get(domain_field))
            and str(record.get("fields", {}).get(SETTINGS["field_rdap"], "")).strip().lower()
            == "need to check"
        ]
    return [
        record
        for record in records
        if normalize_domain(record.get("fields", {}).get(domain_field))
        and str(record.get("fields", {}).get(SETTINGS["field_instant"], "") or "").strip().lower()
        == "available"
        and not str(record.get("fields", {}).get(netim_field, "") or "").strip()
    ]


def is_auth_error(error: Exception) -> bool:
    response = getattr(error, "response", None)
    return getattr(response, "status_code", None) in {401, 403}


def registrable_domain(domain: str) -> str:
    extracted = PUBLIC_SUFFIX_EXTRACTOR(domain)
    if extracted.domain and extracted.suffix:
        return f"{extracted.domain}.{extracted.suffix}"
    return ""


def check_instant_via_mcp(domains: list[str]) -> tuple[dict[str, str], set[str]]:
    root_to_domains: dict[str, list[str]] = {}
    for domain in domains:
        root = registrable_domain(domain)
        if root:
            root_to_domains.setdefault(root, []).append(domain)
    root_domains = list(root_to_domains)
    root_statuses: dict[str, str] = {}
    snapshot_dates: set[str] = set()
    if not root_domains:
        return {}, snapshot_dates

    with requests.Session() as session:
        initialize = session.post(
            INSTANT_MCP_URL,
            json={
                "jsonrpc": "2.0",
                "id": 1,
                "method": "initialize",
                "params": {
                    "protocolVersion": INSTANT_MCP_PROTOCOL_VERSION,
                    "capabilities": {},
                    "clientInfo": {"name": "email-finder", "version": "1.0.0"},
                },
            },
            headers={"Accept": "application/json, text/event-stream"},
            timeout=30,
        )
        initialize.raise_for_status()
        session_id = initialize.headers.get("Mcp-Session-Id")
        if not session_id:
            raise RuntimeError("Instant MCP did not return a session ID.")

        headers = {
            "Accept": "application/json, text/event-stream",
            "Mcp-Session-Id": session_id,
            "MCP-Protocol-Version": INSTANT_MCP_PROTOCOL_VERSION,
        }
        initialized = session.post(
            INSTANT_MCP_URL,
            json={"jsonrpc": "2.0", "method": "notifications/initialized"},
            headers=headers,
            timeout=30,
        )
        initialized.raise_for_status()

        for request_id, domain_batch in enumerate(chunks(root_domains, 50), start=2):
            response = session.post(
                INSTANT_MCP_URL,
                json={
                    "jsonrpc": "2.0",
                    "id": request_id,
                    "method": "tools/call",
                    "params": {
                        "name": "check_domain_availability",
                        "arguments": {"domains": domain_batch},
                    },
                },
                headers=headers,
                timeout=60,
            )
            response.raise_for_status()
            payload = response.json()
            result = payload.get("result", {})
            if result.get("isError"):
                raise RuntimeError(f"Instant MCP rejected the request: {result.get('content')}")
            content = result.get("structuredContent")
            if not isinstance(content, dict):
                raise RuntimeError("Instant MCP returned no structured results.")
            for item in content.get("results", []):
                if not isinstance(item, dict):
                    continue
                domain = normalize_domain(f"{item.get('label', '')}.{item.get('tld', '')}")
                registered = item.get("isRegistered")
                if registered is True:
                    root_statuses[domain] = "taken"
                elif registered is False:
                    root_statuses[domain] = "available"
                snapshot_date = item.get("isRegisteredAsOf")
                if isinstance(snapshot_date, str) and snapshot_date:
                    snapshot_dates.add(snapshot_date)

    statuses: dict[str, str] = {}
    for root, original_domains in root_to_domains.items():
        root_status = root_statuses.get(root)
        if root_status == "taken":
            statuses.update({domain: "taken" for domain in original_domains})
        elif root_status == "available" and root in original_domains:
            statuses[root] = "available"
    return statuses, snapshot_dates


def _check_instant_via_mcp_fallback(domains: list[str], reason: str) -> dict[str, str] | None:
    print(f"Instant {reason}; switching to official MCP index.", flush=True)
    try:
        statuses, snapshot_dates = check_instant_via_mcp(domains)
        date_label = ", ".join(sorted(snapshot_dates)) or "date unavailable"
        valid_domain_count = sum(bool(registrable_domain(domain)) for domain in domains)
        print(
            f"  Instant MCP returned {len(statuses)}/{valid_domain_count} valid-domain statuses; "
            f"skipped {len(domains) - valid_domain_count} malformed entries "
            f"({date_label}; not live).",
            flush=True,
        )
        return statuses or None
    except Exception as error:
        print(f"  Instant MCP fallback failed: {error}", flush=True)
        return None


def check_instant(domains: list[str]) -> dict[str, str] | None:
    for attempt in range(1, SETTINGS["max_batch_attempts"] + 1):
        try:
            results = scrape_instant_batch(
                domains,
                headless=configured_instant_headless(),
                slow_mo_ms=0,
                wait_timeout_sec=SETTINGS["instant_timeout_sec"],
            )
            confirmed = {
                domain: status
                for domain, (status, _details) in results.items()
                if status in {"available", "taken"}
            }
            if not confirmed:
                raise RuntimeError("Instant returned no confirmed statuses.")
            return confirmed
        except InstantAccessError as error:
            return _check_instant_via_mcp_fallback(domains, f"website blocked ({error})")
        except FileNotFoundError as error:
            print(f"  Instant auth state file unavailable ({error}); stopping without retrying.", flush=True)
            return None
        except Exception as error:
            error_message = str(error).lower()
            if any(
                marker in error_message
                for marker in ("page crashed", "target crashed", "target closed", "browser has been closed")
            ):
                return _check_instant_via_mcp_fallback(domains, f"browser crashed ({error})")
            print(f"  Instant attempt {attempt}/{SETTINGS['max_batch_attempts']} failed: {error}", flush=True)
            if attempt < SETTINGS["max_batch_attempts"]:
                print(f"  Retrying in {SETTINGS['pause_between_batches_sec']} seconds.", flush=True)
                time.sleep(SETTINGS["pause_between_batches_sec"])
    return None


def check_netim_batch(
    context,
    domains: list[str],
    price_results: dict[str, float] | None = None,
) -> dict[str, str] | None:
    attempt = 1
    while attempt <= SETTINGS["max_batch_attempts"]:
        page = context.new_page()
        page.set_default_timeout(10000)
        page.set_default_navigation_timeout(60000)
        try:
            return scrape_netim_batch(
                page,
                domains,
                SETTINGS["netim_timeout_sec"],
                price_results=price_results,
            )
        except NetimAccessError as error:
            print(f"  {error}; stopping Netim to avoid unreliable checks.", flush=True)
            return None
        except NetimRateLimitError as error:
            print(
                f"  {error}; retrying this Airtable batch in {SETTINGS['rate_limit_pause_sec']} seconds.",
                flush=True,
            )
            attempt += 1
            if attempt <= SETTINGS["max_batch_attempts"]:
                time.sleep(SETTINGS["rate_limit_pause_sec"])
        except Exception as error:
            print(f"  Netim attempt {attempt}/{SETTINGS['max_batch_attempts']} failed: {error}", flush=True)
            attempt += 1
            if attempt < SETTINGS["max_batch_attempts"]:
                time.sleep(SETTINGS["pause_between_batches_sec"])
        finally:
            page.close()
    return None


def instant_record_pages(table):
    domain_field = SETTINGS["field_domain"]
    instant_field = SETTINGS["field_instant"]
    formula = f"AND({{{domain_field}}}!='',{{{instant_field}}}=BLANK())"
    return table.iterate(
        page_size=100,
        fields=[domain_field, instant_field],
        formula=formula,
    )


def _has_field_value(value: object) -> bool:
    return value is not None and (not isinstance(value, str) or bool(value.strip()))


def deduplicate_domain_records(table) -> tuple[int, int]:
    domain_field = SETTINGS["field_domain"]
    grouped: dict[str, list[dict]] = {}
    for record in table.all():
        fields = record.get("fields", {})
        domain = normalize_domain(fields.get(domain_field))
        if domain:
            grouped.setdefault(domain, []).append(record)

    redundant_ids: list[str] = []
    preserved_duplicates = 0
    for records in grouped.values():
        if len(records) < 2:
            continue
        ordered = sorted(
            records,
            key=lambda record: sum(
                _has_field_value(value)
                for name, value in record.get("fields", {}).items()
                if name != domain_field
            ),
            reverse=True,
        )
        keeper_fields = ordered[0].get("fields", {})
        for duplicate in ordered[1:]:
            duplicate_fields = duplicate.get("fields", {})
            is_redundant = all(
                name == domain_field
                or not _has_field_value(value)
                or keeper_fields.get(name) == value
                for name, value in duplicate_fields.items()
            )
            if is_redundant:
                redundant_ids.append(duplicate["id"])
            else:
                preserved_duplicates += 1

    deleted = 0
    for start in range(0, len(redundant_ids), 10):
        responses = table.batch_delete(redundant_ids[start : start + 10])
        deleted += sum(bool(response.get("deleted")) for response in responses)
    return deleted, preserved_duplicates


def process_instant_table(table, deduplicate_domains: bool = False) -> None:
    domain_field = SETTINGS["field_domain"]
    instant_field = SETTINGS["field_instant"]
    batch_size = configured_instant_batch_size()
    if deduplicate_domains:
        print("Scanning Airtable for duplicate domains before Instant...", flush=True)
        deleted, preserved = deduplicate_domain_records(table)
        print(
            f"Duplicate cleanup complete: deleted={deleted}; "
            f"preserved_with_unique_data={preserved}.",
            flush=True,
        )
    batch: list[dict] = []
    batch_index = 0
    loaded = 0
    wait_before_next_batch = False
    print("Loading Airtable records with blank Instant status...", flush=True)

    for page_number, page in enumerate(instant_record_pages(table), start=1):
        loaded += len(page)
        if page_number == 1 or page_number % 10 == 0:
            print(f"Loaded {loaded} Instant-eligible records from Airtable...", flush=True)
        for record in page:
            if not normalize_domain(record.get("fields", {}).get(domain_field)):
                continue
            if str(record.get("fields", {}).get(instant_field, "") or "").strip():
                continue
            if wait_before_next_batch:
                time.sleep(SETTINGS["pause_between_batches_sec"])
                wait_before_next_batch = False
            batch.append(record)
            if len(batch) < batch_size:
                continue

            batch_index += 1
            domains = [normalize_domain(item["fields"][domain_field]) for item in batch]
            print(f"Instant batch {batch_index}: {len(batch)} donors", flush=True)
            statuses = check_instant(domains)
            if not statuses:
                print("No confirmed Instant results; leaving this batch blank and stopping.", flush=True)
                raise InstantNoResultsError(
                    "Instant returned no confirmed results. Check Instant access before retrying."
                )
            written = save_statuses(table, batch, instant_field, statuses)
            print(f"  Wrote {written} Instant statuses.", flush=True)
            batch.clear()
            wait_before_next_batch = True

    if batch:
        batch_index += 1
        domains = [normalize_domain(item["fields"][domain_field]) for item in batch]
        print(f"Instant batch {batch_index}: {len(batch)} donors", flush=True)
        statuses = check_instant(domains)
        if not statuses:
            print("No confirmed Instant results; leaving this batch blank and stopping.", flush=True)
            raise InstantNoResultsError(
                "Instant returned no confirmed results. Check Instant access before retrying."
            )
        written = save_statuses(table, batch, instant_field, statuses)
        print(f"  Wrote {written} Instant statuses.", flush=True)

    if batch_index == 0:
        print("No Instant records with a blank status were found.", flush=True)


def process_table(
    table,
    mode: str = "all",
    deduplicate_domains_before_instant: bool = False,
) -> None:
    if mode == "instant":
        process_instant_table(table, deduplicate_domains_before_instant)
        return

    records = table.all()
    domain_field = SETTINGS["field_domain"]
    instant_field = SETTINGS["field_instant"]
    netim_field = SETTINGS["field_netim"]
    check_instant_only = mode in {"all", "instant"}
    check_netim_only = mode in {"all", "netim", "rdap_need_to_check_netim"}

    pending_instant = [
        record
        for record in records
        if check_instant_only
        and normalize_domain(record.get("fields", {}).get(domain_field))
        and not str(record.get("fields", {}).get(instant_field, "") or "").strip()
    ]
    pending_netim = select_netim_records(records, mode) if check_netim_only else []
    pending_prices = [
        record
        for record in records
        if mode in {"all", "netim"}
        and normalize_domain(record.get("fields", {}).get(domain_field))
        and str(record.get("fields", {}).get(netim_field, "") or "").strip()
        and not str(record.get("fields", {}).get(SETTINGS["field_netim_price"], "") or "").strip()
    ]

    print(
        f"Airtable records: {len(records)}; Instant pending: {len(pending_instant)}; "
        f"Netim pending: {len(pending_netim)}"
        + (
            " from RDAP need-to-check."
            if mode == "rdap_need_to_check_netim"
            else f"; Instant available: {len(pending_netim)}."
        ),
        flush=True,
    )

    instant_batches = chunks(pending_instant, configured_instant_batch_size())
    for batch_index, batch in enumerate(instant_batches, start=1):
        domains = [normalize_domain(record["fields"][domain_field]) for record in batch]
        print(f"Instant batch {batch_index}: {len(batch)} donors", flush=True)
        statuses = check_instant(domains)
        if statuses:
            written = save_statuses(table, batch, instant_field, statuses)
            print(f"  Wrote {written} Instant statuses.", flush=True)
            if check_netim_only:
                pending_netim.extend(
                    record
                    for record in batch
                    if statuses.get(normalize_domain(record["fields"][domain_field])) == "available"
                    and not str(record.get("fields", {}).get(netim_field, "") or "").strip()
                )
        else:
            print("  No confirmed Instant results; leaving this batch blank and stopping.", flush=True)
            raise InstantNoResultsError(
                "Instant returned no confirmed results. Check Instant access before retrying."
            )

        if batch_index < len(instant_batches):
            time.sleep(SETTINGS["pause_between_batches_sec"])

    unique_netim: list[dict] = []
    seen_ids: set[str] = set()
    for record in pending_netim:
        if record["id"] not in seen_ids:
            unique_netim.append(record)
            seen_ids.add(record["id"])
    for record in pending_prices:
        if record["id"] not in seen_ids:
            unique_netim.append(record)
            seen_ids.add(record["id"])

    if not unique_netim:
        print("No available donors need a Netim check.", flush=True)
        return

    print(f"Netim checks pending: {len(unique_netim)} donors.", flush=True)
    with sync_playwright() as playwright:
        browser = playwright.chromium.launch(headless=SETTINGS["headless"])
        context = browser.new_context()
        try:
            netim_batches = chunks(unique_netim, SETTINGS["netim_batch_size"])
            for batch_index, batch in enumerate(netim_batches, start=1):
                domains = [normalize_domain(record["fields"][domain_field]) for record in batch]
                print(f"Netim batch {batch_index}/{len(netim_batches)}: {len(batch)} donors", flush=True)
                prices: dict[str, float] | None = (
                    None if mode == "rdap_need_to_check_netim" else {}
                )
                statuses = check_netim_batch(context, domains, prices)
                if statuses is not None:
                    if mode == "rdap_need_to_check_netim":
                        confirmed = {
                            domain: status
                            for domain, status in statuses.items()
                            if status in {"available", "taken"}
                        }
                        status_batch = [
                            record
                            for record in batch
                            if normalize_domain(record.get("fields", {}).get(domain_field)) in confirmed
                        ]
                        written = save_statuses(table, status_batch, netim_field, confirmed)
                        prices_written = 0
                    else:
                        status_batch = [
                            record
                            for record in batch
                            if not str(record.get("fields", {}).get(netim_field, "") or "").strip()
                        ]
                        written = save_statuses(table, status_batch, netim_field, statuses)
                        prices_written = save_prices(table, batch, prices or {})
                    print(
                        f"  Wrote {written} Netim statuses and {prices_written} Netim prices.",
                        flush=True,
                    )
                else:
                    print("  Netim batch left blank; stopping for a safe restart.", flush=True)
                    break

                if batch_index < len(netim_batches):
                    time.sleep(SETTINGS["pause_between_batches_sec"])
        finally:
            context.close()
            browser.close()


def main() -> int:
    parser = argparse.ArgumentParser(description="Check Airtable donor domains on Instant and Netim.")
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument("--instant-only", action="store_true", help="Check only Instant Domain Search.")
    modes.add_argument("--netim-only", action="store_true", help="Check only Netim status and price.")
    modes.add_argument(
        "--rdap-need-to-check-netim",
        action="store_true",
        help="Check only RDAP need-to-check donors on Netim and write confirmed statuses.",
    )
    parser.add_argument(
        "--deduplicate-domains-before-instant",
        action="store_true",
        help="Delete only redundant Airtable domain rows before an Instant-only run.",
    )
    args = parser.parse_args()
    if args.deduplicate_domains_before_instant and not args.instant_only:
        parser.error("--deduplicate-domains-before-instant requires --instant-only")
    mode = (
        "instant"
        if args.instant_only
        else "netim"
        if args.netim_only
        else "rdap_need_to_check_netim"
        if args.rdap_need_to_check_netim
        else "all"
    )

    load_local_env()
    token = os.environ.get("AIRTABLE_TOKEN", "").strip()
    if not token:
        print("AIRTABLE_TOKEN is missing. Add it to the project .env file.", flush=True)
        return 1

    try:
        table = Api(token).table(SETTINGS["base_id"], SETTINGS["table_id"])
        process_table(table, mode, args.deduplicate_domains_before_instant)
    except InstantNoResultsError as error:
        print(f"Instant check failed: {error}", flush=True)
        return 1
    except Exception as error:
        if is_auth_error(error):
            print(
                "Airtable returned 401/403. Replace AIRTABLE_TOKEN in the local .env with a token "
                "that has data.records:read and data.records:write access to this base.",
                flush=True,
            )
            return 1
        raise
    return 0


if __name__ == "__main__":
    raise SystemExit(main())