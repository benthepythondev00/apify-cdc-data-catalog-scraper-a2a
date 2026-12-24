#!/usr/bin/env python3
"""Generate the A2A v1.0 Agent Card, agents.json catalog and Actor snapshot for the CDC Data Catalog Scraper.

Reads the public Apify Store API (no key required):
    GET https://api.apify.com/v2/acts/benthepythondev~cdc-data-catalog-scraper

Usage:
    python3 scripts/generate_card.py --write
    python3 scripts/generate_card.py --check

--write regenerates data/cdc-data-catalog-scraper-actor.json, agent-card.json and agents.json.
--check compares live Store metadata with the committed files and exits non-zero on drift.
Use --base-url (or A2A_PUBLIC_URL) to change the deployment origin baked into the files.
"""
from __future__ import annotations

import argparse
import copy
import json
import os
import pathlib
import urllib.error
import urllib.request
from datetime import datetime, timezone

ROOT = pathlib.Path(__file__).resolve().parents[1]
SNAPSHOT_PATH = ROOT / "data" / "cdc-data-catalog-scraper-actor.json"
CARD_PATH = ROOT / "agent-card.json"
AGENTS_PATH = ROOT / "agents.json"

ACTOR_OWNER = "benthepythondev"
ACTOR_NAME = "cdc-data-catalog-scraper"
ACTOR_API_URL = f"https://api.apify.com/v2/acts/{ACTOR_OWNER}~{ACTOR_NAME}"
ACTOR_PRODUCT_URL = f"https://apify.com/{ACTOR_OWNER}/{ACTOR_NAME}"
PROVIDER_ORG = "benthepythondev"
PROVIDER_URL = f"https://apify.com/{ACTOR_OWNER}"
REPO_URL = "https://github.com/benthepythondev00/apify-cdc-data-catalog-scraper-a2a"
DEFAULT_BASE_URL = "https://apify-cdc-data-catalog-scraper-a2a.example.com"
A2A_PATH = "/a2a"
CARD_VERSION = "1.0.0"

SKILL_SEARCH_ID = "cdc.search_datasets"
SKILL_SUMMARY_ID = "cdc.dataset_summary"

MAX_QUERY_LENGTH = 200
MAX_RESULTS = 1000
DEFAULT_MAX_RESULTS = 3
DEFAULT_QUERY = "health"


def _now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _fetch_json(url: str) -> dict:
    request = urllib.request.Request(
        url,
        method="GET",
        headers={"Accept": "application/json", "User-Agent": "cdc-a2a-generator/1.0", "X-IE-Probe": "1"},
    )
    with urllib.request.urlopen(request, timeout=30) as response:
        return json.loads(response.read().decode("utf-8"))


def fetch_actor() -> dict:
    payload = _fetch_json(ACTOR_API_URL)
    data = payload.get("data") if isinstance(payload, dict) else None
    if not isinstance(data, dict) or data.get("name") != ACTOR_NAME:
        raise RuntimeError(f"unexpected Apify Store response for {ACTOR_API_URL}")
    return data


def _current_pricing(actor: dict) -> dict:
    infos = actor.get("pricingInfos") or []
    if not infos:
        return {"model": "UNKNOWN", "events": []}
    current = infos[-1]
    events = []
    for key, event in (current.get("pricingPerEvent") or {}).get("actorChargeEvents", {}).items():
        tiered = event.get("eventTieredPricingUsd") or {}
        free_tier = tiered.get("FREE") or {}
        price = free_tier.get("tieredEventPriceUsd")
        if price is None:
            price = event.get("eventPriceUsd")
        events.append(
            {
                "key": key,
                "title": event.get("eventTitle") or key,
                "description": event.get("eventDescription") or "",
                "price_usd_free": price,
                "primary": bool(event.get("isPrimaryEvent")),
                "one_time": bool(event.get("isOneTimeEvent")),
            }
        )
    events.sort(key=lambda e: (not e["one_time"], e["key"]))
    return {"model": current.get("pricingModel") or "UNKNOWN", "events": events}


def _latest_version(actor: dict) -> str:
    latest = (actor.get("taggedBuilds") or {}).get("latest") or {}
    build = str(latest.get("buildNumber") or "").strip()
    if build and build.count(".") == 2:
        return build
    return CARD_VERSION


def _example_input(actor: dict) -> dict:
    raw = (actor.get("exampleRunInput") or {}).get("body") or "{}"
    try:
        parsed = json.loads(raw)
    except ValueError:
        parsed = {}
    return parsed if isinstance(parsed, dict) else {}


def snapshot_from_actor(actor: dict) -> dict:
    stats = actor.get("stats") or {}
    return {
        "actor": f"{ACTOR_OWNER}/{ACTOR_NAME}",
        "actor_id": actor.get("id"),
        "name": actor.get("name"),
        "title": actor.get("title"),
        "username": actor.get("username"),
        "description": actor.get("description"),
        "categories": actor.get("categories") or [],
        "picture_url": actor.get("pictureUrl") or "",
        "store_url": ACTOR_PRODUCT_URL,
        "version": _latest_version(actor),
        "pricing": _current_pricing(actor),
        "example_input": _example_input(actor),
        "stats": {
            "total_runs": stats.get("totalRuns"),
            "total_users": stats.get("totalUsers"),
            "users_30d": stats.get("totalUsers30Days"),
        },
        "generated_at": _now(),
    }


def _input_schema() -> dict:
    return {
        "type": "object",
        "properties": {
            "query": {
                "type": "string",
                "maxLength": MAX_QUERY_LENGTH,
                "default": DEFAULT_QUERY,
                "description": (
                    "Dataset or topic keywords searched against the CDC data catalog on data.cdc.gov, such as "
                    "health, cancer, diabetes, PLACES or vaccination. 1 to 200 characters. Omitted or blank uses "
                    "health, matching the Actor default."
                ),
            },
            "maxResults": {
                "type": "integer",
                "minimum": 1,
                "maximum": MAX_RESULTS,
                "default": DEFAULT_MAX_RESULTS,
                "description": (
                    "Maximum dataset rows returned, 1 to 1000. The Actor passes maxResults as the Socrata catalog "
                    "limit and slices the response, so a run returns at most the requested number of rows."
                ),
            },
        },
        "additionalProperties": False,
        "required": [],
    }


def _search_output_schema() -> dict:
    return {
        "type": "object",
        "properties": {
            "skill": {"type": "string"},
            "input": {"type": "object"},
            "count": {"type": "integer"},
            "items": {
                "type": "array",
                "items": {
                    "type": "object",
                    "description": (
                        "One normalized CDC Data Catalog row with fields dataset_id, name, description, type, "
                        "updated_at, page_views, domain, category, tags, permalink, source and scraped_at. "
                        "dataset_id is the Socrata resource id (for example swc5-untb), domain is data.cdc.gov, "
                        "tags is an array of strings or null, and source is the label CDC Data Catalog."
                    ),
                },
            },
            "runId": {"type": "string"},
            "datasetId": {"type": "string"},
            "source": {"type": "string"},
            "note": {"type": "string"},
        },
    }


def _summary_output_schema() -> dict:
    return {
        "type": "object",
        "properties": {
            "skill": {"type": "string"},
            "input": {"type": "object"},
            "count": {"type": "integer"},
            "items": {"type": "array", "items": {"type": "object"}},
            "summary": {
                "type": "object",
                "properties": {
                    "dataset_count": {"type": "integer"},
                    "unique_dataset_count": {"type": "integer"},
                    "category_count": {"type": "integer"},
                    "by_category": {"type": "object"},
                    "by_type": {"type": "object"},
                    "by_domain": {"type": "object"},
                    "with_description_count": {"type": "integer"},
                    "with_updated_at_count": {"type": "integer"},
                    "with_page_views_count": {"type": "integer"},
                    "with_tags_count": {"type": "integer"},
                    "with_permalink_count": {"type": "integer"},
                    "tag_count": {"type": "integer"},
                    "top_tags": {"type": "object"},
                    "page_views_total": {"type": "integer"},
                    "page_views_average": {"type": ["number", "null"]},
                    "page_views_median": {"type": ["number", "null"]},
                    "page_views_max": {"type": ["integer", "null"]},
                    "top_datasets_by_page_views": {"type": "array", "items": {"type": "object"}},
                    "note": {"type": "string"},
                },
            },
            "runId": {"type": "string"},
            "datasetId": {"type": "string"},
            "source": {"type": "string"},
            "note": {"type": "string"},
        },
    }


def _skills() -> list[dict]:
    return [
        {
            "id": SKILL_SEARCH_ID,
            "name": "Search the CDC data catalog for public health datasets with identifiers, categories and permalinks",
            "description": (
                "Query the public CDC data catalog on data.cdc.gov through the Apify Actor and return one "
                "structured row per dataset or chart. Maps directly to the Apify Actor input schema: query "
                "(dataset or topic keywords such as health, cancer, diabetes, PLACES or vaccination, default "
                "health, up to 200 characters) and maxResults (1 to 1000, default 3). Rows carry dataset_id, "
                "name, description, type, updated_at, page_views, domain, category, tags, permalink, source and "
                "scraped_at. A no-match search makes the Actor run end FAILED; the server returns a failed task "
                "with the run message."
            ),
            "tags": [
                "cdc",
                "public-health",
                "open-data",
                "datasets",
                "data-catalog",
                "socrata",
                "data-cdc-gov",
                "health-data",
                "dataset-search",
                "apify",
                "web-scraping",
            ],
            "examples": [
                "Search CDC for cancer datasets, maxResults 10",
                "Find 25 public health datasets about diabetes",
                "{\"query\": \"health\", \"maxResults\": 3}",
            ],
            "inputModes": ["application/json", "text/plain"],
            "outputModes": ["application/json", "text/plain"],
        },
        {
            "id": SKILL_SUMMARY_ID,
            "name": "Summarize CDC data catalog search results by category, type, tags and page views",
            "description": (
                "Run the same CDC data catalog search and return deterministic aggregates computed only from "
                "the returned rows: dataset_count, unique_dataset_count, category_count, by_category, by_type, "
                "by_domain, coverage counts for descriptions, update dates, page views, tags and permalinks, "
                "tag_count, top_tags, page_views totals, averages, medians and maxima, and the top 10 datasets "
                "by page views. No figure is estimated or invented; page_views is the point-in-time total "
                "reported by data.cdc.gov."
            ),
            "tags": [
                "cdc",
                "public-health",
                "open-data",
                "dataset-statistics",
                "data-catalog",
                "category-analysis",
                "tags",
                "page-views",
                "health-data",
                "apify",
            ],
            "examples": [
                "Summarize CDC datasets for cancer",
                "Dataset stats for health, maxResults 15",
                "{\"skill\": \"cdc.dataset_summary\", \"query\": \"health\", \"maxResults\": 15}",
            ],
            "inputModes": ["application/json", "text/plain"],
            "outputModes": ["application/json", "text/plain"],
        },
    ]


def build_card(snapshot: dict, base_url: str) -> dict:
    clean = (base_url or DEFAULT_BASE_URL).rstrip("/")
    card = {
        "name": snapshot["title"],
        "description": snapshot["description"],
        "supportedInterfaces": [
            {"url": clean + A2A_PATH, "protocolBinding": "JSONRPC", "protocolVersion": "1.0"}
        ],
        "provider": {"organization": PROVIDER_ORG, "url": PROVIDER_URL},
        "version": snapshot["version"],
        "documentationUrl": snapshot["store_url"],
        "capabilities": {"streaming": False, "pushNotifications": False, "extendedAgentCard": False},
        "defaultInputModes": ["application/json", "text/plain"],
        "defaultOutputModes": ["application/json", "text/plain"],
        "skills": _skills(),
    }
    if snapshot.get("picture_url"):
        card["iconUrl"] = snapshot["picture_url"]
    return card


def build_agents(snapshot: dict, base_url: str) -> list[dict]:
    clean = (base_url or DEFAULT_BASE_URL).rstrip("/")
    input_schema = _input_schema()
    return [
        {
            "name": snapshot["title"],
            "description": snapshot["description"],
            "url": clean + A2A_PATH,
            "version": snapshot["version"],
            "capabilities": [
                {
                    "name": "search_datasets",
                    "description": (
                        "Query the public CDC data catalog on data.cdc.gov and return dataset rows with "
                        "identifiers, names, descriptions, types, update dates, page views, domains, categories, "
                        "tags and permalinks."
                    ),
                    "input_schema": input_schema,
                    "output_schema": _search_output_schema(),
                },
                {
                    "name": "dataset_summary",
                    "description": (
                        "Aggregate returned CDC Data Catalog rows into category, type and domain counts, coverage "
                        "counts, tag frequencies, page view statistics and the top datasets by page views."
                    ),
                    "input_schema": input_schema,
                    "output_schema": _summary_output_schema(),
                },
            ],
            "authentication": {"type": "none"},
            "logo_url": snapshot.get("picture_url", ""),
            "agent_card_url": clean + "/.well-known/agent-card.json",
            "documentation_url": snapshot["store_url"],
        }
    ]


def _dump(path: pathlib.Path, payload) -> None:
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def _stable_snapshot(snapshot: dict) -> dict:
    data = copy.deepcopy(snapshot)
    data.pop("generated_at", None)
    data.pop("stats", None)
    return data


def _committed_base_url() -> str:
    if CARD_PATH.is_file():
        try:
            card = json.loads(CARD_PATH.read_text(encoding="utf-8"))
            url = (card.get("supportedInterfaces") or [{}])[0].get("url") or ""
            if url.endswith(A2A_PATH):
                return url[: -len(A2A_PATH)]
        except ValueError:
            pass
    return os.environ.get("A2A_PUBLIC_URL") or DEFAULT_BASE_URL


def write_all(base_url: str | None = None) -> dict:
    base = (base_url or os.environ.get("A2A_PUBLIC_URL") or _committed_base_url()).rstrip("/")
    snapshot = snapshot_from_actor(fetch_actor())
    _dump(SNAPSHOT_PATH, snapshot)
    _dump(CARD_PATH, build_card(snapshot, base))
    _dump(AGENTS_PATH, build_agents(snapshot, base))
    return snapshot


def check(base_url: str | None = None) -> tuple[bool, str]:
    base = (base_url or _committed_base_url()).rstrip("/")
    live = snapshot_from_actor(fetch_actor())
    committed = json.loads(SNAPSHOT_PATH.read_text(encoding="utf-8"))
    card = json.loads(CARD_PATH.read_text(encoding="utf-8"))
    agents = json.loads(AGENTS_PATH.read_text(encoding="utf-8"))

    problems = []
    if _stable_snapshot(live) != _stable_snapshot(committed):
        for key in sorted(set(_stable_snapshot(live)) | set(_stable_snapshot(committed))):
            if _stable_snapshot(live).get(key) != _stable_snapshot(committed).get(key):
                problems.append(f"snapshot field drift: {key}")
    if card != build_card(live, base):
        problems.append("agent-card.json does not match live Store metadata")
    if agents != build_agents(live, base):
        problems.append("agents.json does not match live Store metadata")
    if problems:
        return False, "FAILED: " + "; ".join(problems)
    return True, (
        f"ok: {live['title']} v{live['version']} matches the committed snapshot, "
        f"agent-card.json and agents.json (base {base})"
    )


def validate_card(card: dict) -> list[str]:
    errors = []
    for field in ("name", "description", "version"):
        if not isinstance(card.get(field), str) or not card[field].strip():
            errors.append(f"missing required field: {field}")
    interfaces = card.get("supportedInterfaces")
    if not isinstance(interfaces, list) or not interfaces:
        errors.append("supportedInterfaces must be a non-empty array")
    else:
        first = interfaces[0]
        if not isinstance(first, dict):
            errors.append("supportedInterfaces[0] must be an object")
        else:
            if not str(first.get("url", "")).startswith("https://"):
                errors.append("supportedInterfaces[0].url must be an https URL")
            if first.get("protocolBinding") != "JSONRPC":
                errors.append("supportedInterfaces[0].protocolBinding must be JSONRPC")
            if first.get("protocolVersion") != "1.0":
                errors.append("supportedInterfaces[0].protocolVersion must be 1.0")
    provider = card.get("provider")
    if not isinstance(provider, dict) or not provider.get("organization") or not provider.get("url"):
        errors.append("provider.organization and provider.url are required")
    caps = card.get("capabilities")
    if not isinstance(caps, dict) or not all(
        isinstance(caps.get(k), bool) for k in ("streaming", "pushNotifications", "extendedAgentCard")
    ):
        errors.append("capabilities must declare streaming, pushNotifications and extendedAgentCard booleans")
    for mode_field in ("defaultInputModes", "defaultOutputModes"):
        modes = card.get(mode_field)
        if not isinstance(modes, list) or not modes:
            errors.append(f"{mode_field} must be a non-empty array")
    skills = card.get("skills")
    if not isinstance(skills, list) or not skills:
        errors.append("skills must be a non-empty array")
    else:
        for idx, skill in enumerate(skills):
            if not isinstance(skill, dict):
                errors.append(f"skills[{idx}] must be an object")
                continue
            for key in ("id", "name", "description", "tags"):
                if not skill.get(key):
                    errors.append(f"skills[{idx}].{key} is required")
    return errors


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Generate A2A discovery files for the CDC Data Catalog Scraper")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--write", action="store_true", help="regenerate the committed files from the live Store API")
    mode.add_argument("--check", action="store_true", help="verify the committed files match the live Store API")
    parser.add_argument(
        "--base-url", default=None, help="public deployment origin (default from agent-card.json or A2A_PUBLIC_URL)"
    )
    args = parser.parse_args(argv)

    if args.check:
        ok, message = check(args.base_url)
        print(message)
        return 0 if ok else 1

    snapshot = write_all(args.base_url)
    card = json.loads(CARD_PATH.read_text(encoding="utf-8"))
    errors = validate_card(card)
    if errors:
        print("generated card failed validation: " + "; ".join(errors))
        return 1
    print(
        f"wrote agent-card.json, agents.json and data/cdc-data-catalog-scraper-actor.json for "
        f"{snapshot['title']} (v{snapshot['version']}, {len(card['skills'])} skills)"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
