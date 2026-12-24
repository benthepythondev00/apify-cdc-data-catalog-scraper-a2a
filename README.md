# CDC Data Catalog Scraper A2A Agent

A self-hostable [Agent-to-Agent (A2A) protocol v1.0](https://a2a-protocol.org/latest/) Agent Card and JSON-RPC 2.0 server for the public [CDC Data Catalog Scraper Apify Actor](https://apify.com/benthepythondev/cdc-data-catalog-scraper). AI agents discover the card at `/.well-known/agent-card.json`, read its two skills, and send tasks to `POST /a2a`. The server runs the Apify Actor, maps the response to A2A task artifacts, and returns normalized CDC Data Catalog dataset rows or a deterministic catalog summary.

The Actor queries the public Socrata catalog API scoped to the CDC data catalog on `data.cdc.gov` and returns one row per dataset, chart or other catalog resource with the Socrata resource id, name, description, type, update date, total page views, domain, category, tags and permalink, plus the `source` label and a `scraped_at` timestamp. No login, account or API key on CDC or Socrata is required. A search with no matches makes the Actor run end FAILED with a clear message, which the server returns as a failed A2A task.

Everything uses the Python standard library (Python 3.9 or newer). There are no third-party dependencies.

## What is in this repository

| File | Purpose |
| --- | --- |
| `server.py` | A2A v1.0 HTTP server: `GET /.well-known/agent-card.json`, `GET /.well-known/agents.json`, `POST /a2a` (JSON-RPC 2.0), `GET /health`. |
| `agent-card.json` | Committed A2A v1.0 Agent Card for the CDC Data Catalog Scraper agent. |
| `agents.json` | `agents.json` catalog entry (array format) with the agent's two capabilities and JSON Schemas. |
| `data/cdc-data-catalog-scraper-actor.json` | Snapshot of the live Apify Store metadata used to build the card. |
| `scripts/generate_card.py` | Regenerates the card, catalog and snapshot from the public Apify Store API (`--write`, `--check`). |
| `tests/test_server.py` | Offline test suite: card schema, JSON-RPC methods, task lifecycle, cancellation, auth, text intent parsing, summary math and a local mock of the Apify API. |
| `Dockerfile` | Container entry point for the server. |

## Quick start

```bash
git clone https://github.com/benthepythondev00/apify-cdc-data-catalog-scraper-a2a.git
cd apify-cdc-data-catalog-scraper-a2a
python3 -m unittest discover -s tests -v

export APIFY_TOKEN=<your Apify API token>
export A2A_PUBLIC_URL=https://your-agent-host.example
python3 server.py --host 127.0.0.1 --port 8787
```

`GET /health` returns `{"status": "healthy"}`. The Agent Card is served at
`http://127.0.0.1:8787/.well-known/agent-card.json`.

Environment variables:

| Variable | Required | Purpose |
| --- | --- | --- |
| `APIFY_TOKEN` | yes for searches | Apify API token used to run `benthepythondev/cdc-data-catalog-scraper`. |
| `A2A_PUBLIC_URL` | recommended | Public HTTPS origin baked into the served card and catalog URLs. |
| `A2A_BEARER_TOKEN` | when exposed publicly | When set, `POST /a2a` requires `Authorization: Bearer <token>` and the served card declares the bearer scheme. |
| `APIFY_BASE_URL` | no | Override the Apify API base (default `https://api.apify.com`). |
| `A2A_ACTOR_ID` | no | Override the Actor id (default `benthepythondev~cdc-data-catalog-scraper`). |
| `A2A_RUN_TIMEOUT` | no | Seconds to wait for one Actor run (default `240`). |

The committed `agent-card.json` and `agents.json` use the RFC 2606 reserved host `https://apify-cdc-data-catalog-scraper-a2a.example.com` as the deployment placeholder. The server replaces that origin at request time with `A2A_PUBLIC_URL` (or the request `Host` header), so the card served at `/.well-known/agent-card.json` always advertises the real endpoint. If you deploy at `https://agent.example.org`, set `A2A_PUBLIC_URL=https://agent.example.org` and the served interface URL becomes `https://agent.example.org/a2a`.

## Agent Card

The card at `GET /.well-known/agent-card.json` follows the A2A v1.0 AgentCard shape:

- `supportedInterfaces`: one JSON-RPC interface (`protocolBinding: "JSONRPC"`, `protocolVersion: "1.0"`) at `/a2a`.
- `provider`: `benthepythondev`, `https://apify.com/benthepythondev`.
- `documentationUrl` and skill links: the live product page on apify.com.
- `capabilities`: `streaming`, `pushNotifications` and `extendedAgentCard` are `false`.
- `skills`: `cdc.search_datasets` and `cdc.dataset_summary`.
- Caching headers: `Cache-Control: public, max-age=3600` and an `ETag` (conditional `If-None-Match` returns 304).
- `iconUrl`: the live Actor icon from the Store snapshot.

The same server serves `GET /.well-known/agents.json`, an array-based multi-agent catalog entry with each capability's `input_schema` and `output_schema` (see [agents.json spec](https://www.a2a-registry.org/resources/agents-json-spec)).

## Skills

### `cdc.search_datasets`

Queries the public CDC data catalog through the Apify Actor and returns one structured row per catalog resource. The input maps directly to the Apify Actor input:

| Field | Type | Default | Notes |
| --- | --- | --- | --- |
| `query` | string | `health` | Dataset or topic keywords searched against the CDC data catalog on `data.cdc.gov`, such as `health`, `cancer`, `diabetes`, `PLACES` or `vaccination`. Up to 200 characters. Omitted or blank uses `health`, matching the Actor default. |
| `maxResults` | integer | `3` | 1 to 1000. The Actor passes `maxResults` as the Socrata catalog `limit` and slices the response, so a run returns at most the requested number of rows. |

Output artifact: JSON with `skill`, `input`, `count`, `items`, `runId`, `datasetId` and `source` (the apify.com product URL), plus a plain-text summary part. Row fields:

| Field | Type | Description |
| --- | --- | --- |
| `dataset_id` | string | Socrata resource id, such as `swc5-untb`. |
| `name` | string or null | Human-readable dataset or resource title from the CDC catalog. |
| `description` | string or null | Resource description with HTML tags stripped and whitespace collapsed. Some catalog entries have no description. |
| `type` | string or null | Catalog resource type, such as `dataset` or `chart`. |
| `updated_at` | string or null | Source update timestamp in UTC ISO 8601 form. |
| `page_views` | integer or null | Total page view count reported by `data.cdc.gov` at run time. |
| `domain` | string or null | Catalog domain, normally `data.cdc.gov`. |
| `category` | string or null | Catalog category, such as `500 Cities & Places` or `National Center for Health Statistics`. |
| `tags` | array or null | Catalog tags as an array of strings, or `null` when the resource has no tags. |
| `permalink` | string or null | Public resource page URL, such as `https://data.cdc.gov/d/swc5-untb`. |
| `source` | string | Label `CDC Data Catalog`. |
| `scraped_at` | string | UTC ISO 8601 timestamp recorded when the Actor built the row. |

Notes from the Actor's documented behavior:

- The Actor requests `https://api.us.socrata.com/api/catalog/v1?q=<query>&search_context=data.cdc.gov&limit=<maxResults>` with retries and returns the rows from `results`, sliced to `maxResults`.
- When a run finds no matching records, the Actor raises an error, so the run ends `FAILED` with a message such as `CDC Data Catalog returned no matching records. Check the input filters and try again.` The server returns a failed A2A task carrying the run message; no rows are invented. If a future Actor build emits the `{"status": "no_results"}` marker row instead, the server drops that marker and completes the task with `count: 0`, `items: []` and the marker message in `note`.
- A run that ends `FAILED`, `ABORTED` or `TIMED-OUT` for any reason produces a failed task carrying the Apify run status message.
- Rows reflect the public CDC data catalog at run time. Page view totals, ranking and catalog metadata come from `data.cdc.gov`; verify consequential public health decisions against the linked authoritative source.

### `cdc.dataset_summary`

Runs the same CDC data catalog search and computes aggregates from the returned rows only:

- `dataset_count`, `unique_dataset_count`, `category_count`
- `by_category`, `by_type` and `by_domain` counts (top 15 each, sorted by count then name)
- `with_description_count`, `with_updated_at_count`, `with_page_views_count`, `with_tags_count`, `with_permalink_count`
- `tag_count` and `top_tags` (top 15 tag frequencies)
- `page_views_total`, `page_views_average`, `page_views_median`, `page_views_max`
- `top_datasets_by_page_views`: up to 10 unique datasets sorted by page view count, then dataset id, with `dataset_id`, `name`, `category`, `page_views`, `updated_at` and `permalink`
- `note` reminding that counts are returned rows, that `page_views` is a point-in-time `data.cdc.gov` total, and that empty-run marker rows are excluded

No trend, popularity claim or health conclusion is estimated or invented. Rows without a numeric value for a metric are left out of that metric's average, median and max.

## JSON-RPC endpoint

Send JSON-RPC 2.0 requests to `POST /a2a` with the A2A `A2A-Version: 1.0` header. Methods implemented:
`SendMessage`, `GetTask`, `ListTasks`, `CancelTask`. Unsupported capabilities return the A2A error codes:
`-32004` for streaming and extended card requests, `-32003` for push notification configuration, `-32001` for unknown tasks, `-32002` for canceling a finished task, `-32009` for an unsupported `A2A-Version`.

Search example:

```bash
curl -s -X POST http://127.0.0.1:8787/a2a \
  -H 'Content-Type: application/json' \
  -H 'A2A-Version: 1.0' \
  -d '{
    "jsonrpc": "2.0",
    "id": 1,
    "method": "SendMessage",
    "params": {
      "message": {
        "messageId": "msg-1",
        "role": "ROLE_USER",
        "parts": [
          {"data": {"query": "cancer", "maxResults": 5}}
        ]
      }
    }
  }'
```

The response is `{"result": {"task": {...}}}` with `status.state` set to `TASK_STATE_COMPLETED` and the rows in `artifacts[0].parts[0].data`. A plain-text part also works: `Search CDC for cancer datasets, maxResults 5` maps to `query="cancer"` and `maxResults=5`. Add `configuration.returnImmediately: true` to return the task before the Actor finishes, then poll `GetTask` or call `CancelTask`.

Summary example: include `"skill": "cdc.dataset_summary"` in the data part, or write a request such as `Summarize CDC datasets for cancer` or `Dataset stats for health, maxResults 15`.

A task is kept in process memory (last 500 tasks) and is not persisted across restarts. Use `historyLength` and `includeArtifacts` on `GetTask` and `ListTasks` to control response size.

## Deploying

Run behind an HTTPS reverse proxy and set `A2A_PUBLIC_URL` to the public origin. Set `A2A_BEARER_TOKEN` whenever the endpoint is reachable from the public internet, because every request runs the paid Apify Actor on the server's Apify account.

```bash
docker build -t cdc-data-catalog-a2a .
docker run --rm -p 8787:8787 \
  -e APIFY_TOKEN=<your Apify token> \
  -e A2A_PUBLIC_URL=https://your-agent-host.example \
  -e A2A_BEARER_TOKEN=<random token> \
  cdc-data-catalog-a2a
```

## Registry discovery

- Agent Card: `https://<your-host>/.well-known/agent-card.json`
- Multi-agent catalog: `https://<your-host>/.well-known/agents.json`
- Public A2A registries can index the card URL once the server is reachable; the A2A protocol discovery guide lists well-known URI and registry mechanisms: https://a2a-protocol.org/latest/topics/agent-discovery/

## Keeping the card current

```bash
python3 scripts/generate_card.py --check   # compares live Apify Store metadata with the committed files
python3 scripts/generate_card.py --write   # refreshes data/cdc-data-catalog-scraper-actor.json, agent-card.json and agents.json
```

The generator reads the public Apify Store API and needs no key. `--check` exits non-zero if the Actor title, description, version, icon, categories, pricing model or example input drifts from the committed snapshot.

## Pricing and terms

The CDC Data Catalog Scraper Actor is pay-per-event on Apify. In the committed snapshot of the live Store metadata (Actor version 1.0.1, 144 total runs, 2 users all time, 1 user in the last 30 days), the Actor Start event is $0.00005 per event on the Free plan (one event per GB of memory, minimum one), and each dataset item is $0.002 on the Free plan; paid Apify plans receive tiered discounts ($0.000045 and $0.0018 on Bronze, $0.0000425 and $0.0017 on Silver, $0.00004 and $0.0016 on Gold). Each returned row is pushed as one dataset item. Live prices, plan discounts, limits and terms are on the product page:
https://apify.com/benthepythondev/cdc-data-catalog-scraper

This project is an independent A2A wrapper around the public Apify Actor. It is not endorsed by Apify or by the CDC. The Actor page on apify.com is the authoritative source for pricing and terms. Catalog metadata comes from the public Socrata API scoped to `data.cdc.gov`; verify public health data against the linked authoritative source.

## License

MIT. See `LICENSE`.
