import http.server
import json
import pathlib
import sys
import threading
import time
import unittest
import urllib.error
import urllib.parse
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "scripts"))
import generate_card  # noqa: E402
import server  # noqa: E402

PRODUCT_URL = "https://apify.com/benthepythondev/cdc-data-catalog-scraper"
FAILURE_QUERY = "force-failure"
EMPTY_QUERY = "no-such-dataset-xyz"
MARKER_QUERY = "marker-no-results"
SLOW_QUERY = "slow-dataset"

FIXTURE_ROWS = [
    {
        "dataset_id": "swc5-untb",
        "name": "PLACES: Local Data for Better Health, County Data, 2025 release",
        "description": "Model-based county estimates for 40 health measures.",
        "type": "dataset",
        "updated_at": "2026-12-14T22:21:25.000Z",
        "page_views": 232623,
        "domain": "data.cdc.gov",
        "category": "500 Cities & Places",
        "tags": ["health", "county", "places", "prevalence"],
        "permalink": "https://data.cdc.gov/d/swc5-untb",
        "source": "CDC Data Catalog",
        "scraped_at": "2026-12-24T00:00:00+00:00",
    },
    {
        "dataset_id": "muzy-jte6",
        "name": "Weekly Provisional Counts of Deaths by State and Select Causes, 2020-2023",
        "description": "Weekly death counts by state and cause.",
        "type": "dataset",
        "updated_at": "2026-12-10T00:00:00.000Z",
        "page_views": 1169862,
        "domain": "data.cdc.gov",
        "category": "National Center for Health Statistics",
        "tags": ["cancer", "mortality", "weekly"],
        "permalink": "https://data.cdc.gov/d/muzy-jte6",
        "source": "CDC Data Catalog",
        "scraped_at": "2026-12-24T00:00:00+00:00",
    },
    {
        "dataset_id": "3crz-97tw",
        "name": "Cancer Research Citation Search",
        "description": "",
        "type": "chart",
        "updated_at": None,
        "page_views": None,
        "domain": "data.cdc.gov",
        "category": "Cancer Research Citation Search",
        "tags": None,
        "permalink": "https://data.cdc.gov/d/3crz-97tw",
        "source": "CDC Data Catalog",
        "scraped_at": "2026-12-24T00:00:00+00:00",
    },
    {
        "dataset_id": "abcd-1234",
        "name": "Chronic Disease Indicators",
        "description": None,
        "type": "dataset",
        "updated_at": "2026-11-01T00:00:00.000Z",
        "page_views": 50000,
        "domain": "data.cdc.gov",
        "category": "500 Cities & Places",
        "tags": ["health", "chronic disease"],
        "permalink": None,
        "source": "CDC Data Catalog",
        "scraped_at": "2026-12-24T00:00:00+00:00",
    },
]

NO_RESULTS_FIXTURE = [{"status": "no_results", "message": "The run finished and found no results for this input."}]

DEFAULT_INPUT = {
    "query": "health",
    "maxResults": 3,
}


class MockApify(http.server.ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(self, address):
        super().__init__(address, MockApifyHandler)
        self.lock = threading.Lock()
        self.actor_inputs = []
        self.runs = {}
        self.aborts = []
        self.counter = 0
        self.token = "test-token"


class MockApifyHandler(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt, *args):
        return

    def _send(self, status, payload):
        body = json.dumps(payload).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _authorized(self):
        query = urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query)
        return query.get("token", [""])[0] == self.server.token

    def do_POST(self):
        if not self._authorized():
            return self._send(401, {"error": {"type": "unauthorized"}})
        path = urllib.parse.urlparse(self.path).path
        length = int(self.headers.get("Content-Length") or 0)
        body = json.loads(self.rfile.read(length).decode("utf-8")) if length else {}
        query = str(body.get("query") or "")
        if path == "/v2/acts/benthepythondev~cdc-data-catalog-scraper/runs":
            with self.server.lock:
                self.server.counter += 1
                run_id = f"run-{self.server.counter}"
                dataset_id = f"ds-{self.server.counter}"
                status = "RUNNING"
                message = "Done. Pushed 4 CDC Data Catalog result(s)."
                marker = False
                if query == FAILURE_QUERY:
                    status = "FAILED"
                    message = "Simulated actor failure"
                elif query == EMPTY_QUERY:
                    status = "FAILED"
                    message = "CDC Data Catalog returned no matching records. Check the input filters and try again."
                elif query == MARKER_QUERY:
                    status = "SUCCEEDED"
                    message = "Done. Pushed 0 CDC Data Catalog result(s)."
                    marker = True
                run = {
                    "id": run_id,
                    "status": status,
                    "defaultDatasetId": dataset_id,
                    "statusMessage": message,
                    "slow": query == SLOW_QUERY,
                    "marker": marker,
                }
                self.server.runs[run_id] = run
                self.server.actor_inputs.append(body)
            return self._send(200, {"data": run})
        if path.startswith("/v2/actor-runs/") and path.endswith("/abort"):
            run_id = path.split("/")[3]
            with self.server.lock:
                run = self.server.runs.get(run_id)
                if run:
                    run["status"] = "ABORTED"
                self.server.aborts.append(run_id)
            return self._send(200, {"data": run or {}})
        return self._send(404, {"error": {"type": "record-not-found"}})

    def do_GET(self):
        if not self._authorized():
            return self._send(401, {"error": {"type": "unauthorized"}})
        path = urllib.parse.urlparse(self.path).path
        if path.startswith("/v2/actor-runs/"):
            run_id = path.split("/")[3]
            with self.server.lock:
                run = self.server.runs.get(run_id)
                if not run:
                    return self._send(404, {"error": {"type": "record-not-found"}})
                if run["status"] == "RUNNING" and not run.get("slow"):
                    run["status"] = "SUCCEEDED"
                payload = {
                    "id": run["id"],
                    "status": run["status"],
                    "defaultDatasetId": run["defaultDatasetId"],
                    "statusMessage": run["statusMessage"],
                }
            return self._send(200, {"data": payload})
        if path.startswith("/v2/datasets/") and path.endswith("/items"):
            dataset_id = path.split("/")[3]
            with self.server.lock:
                marker = any(
                    run.get("defaultDatasetId") == dataset_id and run.get("marker") for run in self.server.runs.values()
                )
            return self._send(200, NO_RESULTS_FIXTURE if marker else FIXTURE_ROWS)
        return self._send(404, {"error": {"type": "record-not-found"}})


def request(url, method="GET", payload=None, headers=None, raw=None):
    data = None
    request_headers = {"X-IE-Probe": "1"}
    if raw is not None:
        data = raw.encode("utf-8") if isinstance(raw, str) else raw
        request_headers["Content-Type"] = "application/json"
    elif payload is not None:
        data = json.dumps(payload).encode("utf-8")
        request_headers["Content-Type"] = "application/json"
    if headers:
        request_headers.update(headers)
    req = urllib.request.Request(url, data=data, method=method, headers=request_headers)
    try:
        with urllib.request.urlopen(req, timeout=20) as response:
            return response.status, response.headers, response.read()
    except urllib.error.HTTPError as exc:
        return exc.code, exc.headers, exc.read()


class A2AServerTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.mock = MockApify(("127.0.0.1", 0))
        cls.mock_url = f"http://127.0.0.1:{cls.mock.server_address[1]}"
        cls.mock_thread = threading.Thread(target=cls.mock.serve_forever, daemon=True)
        cls.mock_thread.start()
        client = server.ApifyClient(
            token="test-token",
            base_url=cls.mock_url,
            actor="benthepythondev~cdc-data-catalog-scraper",
            timeout=5,
            poll_interval=0.01,
        )
        cls.httpd = server.create_server("127.0.0.1", 0, client=client, public_url="", bearer_token="")
        cls.base = f"http://127.0.0.1:{cls.httpd.server_address[1]}"
        cls.thread = threading.Thread(target=cls.httpd.serve_forever, daemon=True)
        cls.thread.start()

    @classmethod
    def tearDownClass(cls):
        cls.httpd.shutdown()
        cls.httpd.server_close()
        cls.mock.shutdown()
        cls.mock.server_close()

    def rpc(self, method, params=None, headers=None, request_id=1):
        payload = {"jsonrpc": "2.0", "id": request_id, "method": method}
        if params is not None:
            payload["params"] = params
        status, resp_headers, body = request(self.base + "/a2a", "POST", payload, headers)
        self.assertEqual(status, 200)
        return json.loads(body.decode("utf-8"))

    def message(self, data=None, text=None, context_id=None, task_id=None):
        parts = []
        if data is not None:
            parts.append({"data": data, "mediaType": "application/json"})
        if text is not None:
            parts.append({"text": text, "mediaType": "text/plain"})
        message = {"messageId": "msg-" + str(time.time_ns()), "role": "ROLE_USER", "parts": parts}
        if context_id:
            message["contextId"] = context_id
        if task_id:
            message["taskId"] = task_id
        return message

    def last_actor_input(self):
        with self.mock.lock:
            return self.mock.actor_inputs[-1]

    # ---- discovery files -------------------------------------------------------------------------------------------

    def test_card_is_valid_a2a_v1(self):
        status, headers, body = request(self.base + "/.well-known/agent-card.json")
        self.assertEqual(status, 200)
        self.assertEqual(headers.get("Access-Control-Allow-Origin"), "*")
        self.assertIn("max-age=3600", headers.get("Cache-Control", ""))
        self.assertTrue(headers.get("ETag"))
        card = json.loads(body)
        committed = json.loads((ROOT / "agent-card.json").read_text(encoding="utf-8"))
        self.assertEqual(generate_card.validate_card(committed), [])
        self.assertEqual(card["supportedInterfaces"][0]["url"], self.base + "/a2a")
        self.assertEqual(card["skills"], committed["skills"])
        self.assertEqual(card["provider"], committed["provider"])
        self.assertEqual(card["capabilities"], committed["capabilities"])
        self.assertEqual(card["documentationUrl"], PRODUCT_URL)
        self.assertEqual(
            card["provider"], {"organization": "benthepythondev", "url": "https://apify.com/benthepythondev"}
        )
        self.assertEqual(len(card["skills"]), 2)
        self.assertEqual(
            {s["id"] for s in card["skills"]},
            {"cdc.search_datasets", "cdc.dataset_summary"},
        )
        etag = headers["ETag"]
        status2, headers2, body2 = request(
            self.base + "/.well-known/agent-card.json", headers={"If-None-Match": etag}
        )
        self.assertEqual(status2, 304)
        self.assertEqual(body2, b"")

    def test_card_uses_configured_public_url(self):
        card = self.httpd.a2a.card_for("https://agent.example.org")
        self.assertEqual(card["supportedInterfaces"][0]["url"], "https://agent.example.org/a2a")
        catalog = self.httpd.a2a.agents_for("https://agent.example.org")
        self.assertEqual(catalog[0]["url"], "https://agent.example.org/a2a")
        self.assertEqual(catalog[0]["agent_card_url"], "https://agent.example.org/.well-known/agent-card.json")

    def test_agents_catalog_is_valid_array(self):
        status, _, body = request(self.base + "/.well-known/agents.json")
        self.assertEqual(status, 200)
        catalog = json.loads(body)
        self.assertIsInstance(catalog, list)
        self.assertEqual(len(catalog), 1)
        agent = catalog[0]
        for key in ("name", "description", "url", "version", "capabilities", "authentication"):
            self.assertIn(key, agent)
        self.assertEqual(agent["url"], self.base + "/a2a")
        self.assertEqual([c["name"] for c in agent["capabilities"]], ["search_datasets", "dataset_summary"])
        for cap in agent["capabilities"]:
            self.assertEqual(cap["input_schema"]["type"], "object")
            props = cap["input_schema"]["properties"]
            self.assertEqual(props["query"]["type"], "string")
            self.assertEqual(props["query"]["maxLength"], generate_card.MAX_QUERY_LENGTH)
            self.assertEqual(props["query"]["default"], generate_card.DEFAULT_QUERY)
            self.assertEqual(props["maxResults"]["type"], "integer")
            self.assertEqual(props["maxResults"]["minimum"], 1)
            self.assertEqual(props["maxResults"]["maximum"], generate_card.MAX_RESULTS)
            self.assertEqual(props["maxResults"]["default"], generate_card.DEFAULT_MAX_RESULTS)
            self.assertEqual(cap["input_schema"]["required"], [])
            self.assertFalse(cap["input_schema"]["additionalProperties"])

    def test_health_index_aliases_and_404(self):
        status, _, body = request(self.base + "/health")
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(body)["status"], "healthy")
        status, _, body = request(self.base + "/")
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(body)["product_url"], PRODUCT_URL)
        status, _, _ = request(self.base + "/agent-card.json")
        self.assertEqual(status, 200)
        status, _, _ = request(self.base + "/agents.json")
        self.assertEqual(status, 200)
        status, _, _ = request(self.base + "/does-not-exist")
        self.assertEqual(status, 404)
        status, _, _ = request(self.base + "/a2a")
        self.assertEqual(status, 405)
        status, _, _ = request(self.base + "/", "OPTIONS")
        self.assertEqual(status, 204)

    def test_committed_files_match_snapshot(self):
        snapshot = json.loads(
            (ROOT / "data" / "cdc-data-catalog-scraper-actor.json").read_text(encoding="utf-8")
        )
        card = json.loads((ROOT / "agent-card.json").read_text(encoding="utf-8"))
        agents = json.loads((ROOT / "agents.json").read_text(encoding="utf-8"))
        base = card["supportedInterfaces"][0]["url"][: -len("/a2a")]
        self.assertEqual(card, generate_card.build_card(snapshot, base))
        self.assertEqual(agents, generate_card.build_agents(snapshot, base))
        self.assertEqual(card["name"], snapshot["title"])
        self.assertEqual(card["description"], snapshot["description"])
        self.assertEqual(card["version"], snapshot["version"])
        self.assertEqual(card["iconUrl"], snapshot["picture_url"])
        self.assertEqual(snapshot["actor"], "benthepythondev/cdc-data-catalog-scraper")
        self.assertEqual(snapshot["store_url"], PRODUCT_URL)
        self.assertEqual(snapshot["actor_id"], "gh8Yp898PYbJsP2gQ")
        self.assertEqual(
            snapshot["example_input"],
            {
                "query": "health",
                "maxResults": 3,
            },
        )
        self.assertEqual(snapshot["pricing"]["model"], "PAY_PER_EVENT")
        self.assertEqual(
            [e["key"] for e in snapshot["pricing"]["events"]],
            ["apify-actor-start", "apify-default-dataset-item"],
        )
        self.assertEqual(snapshot["pricing"]["events"][1]["price_usd_free"], 0.002)
        self.assertEqual(snapshot["pricing"]["events"][0]["price_usd_free"], 0.00005)

    def test_prose_and_catalog_policy(self):
        snapshot = json.loads(
            (ROOT / "data" / "cdc-data-catalog-scraper-actor.json").read_text(encoding="utf-8")
        )
        for name in ("README.md", "llms.txt"):
            text = (ROOT / name).read_text(encoding="utf-8")
            self.assertNotIn("\u2014", text, name)
            self.assertNotIn("\u2013", text, name)
            self.assertNotIn("github.io", text, name)
        for name in ("agent-card.json", "agents.json"):
            text = (ROOT / name).read_text(encoding="utf-8")
            self.assertNotIn("github.io", text, name)
            self.assertNotIn("\u2013", text, name)
            self.assertNotIn("\u2014", text.replace(snapshot["title"], ""), name)
        readme = (ROOT / "README.md").read_text(encoding="utf-8")
        self.assertIn(PRODUCT_URL, readme)
        policy_files = ("README.md", "llms.txt", "agent-card.json", "agents.json")
        for name in policy_files:
            lowered = (ROOT / name).read_text(encoding="utf-8").lower()
            for forbidden in (
                "gumroad.com",
                "rapidapi.com",
                "api.market",
                "mcpize",
                "zyla",
                "apilayer",
                "apihub",
                "listingrail",
                "whop.com",
                "stripe.com",
                "paddle.com",
                "lemonsqueezy",
                "paypal",
            ):
                self.assertNotIn(forbidden, lowered, f"{forbidden} in {name}")

    # ---- JSON-RPC core ---------------------------------------------------------------------------------------------

    def test_send_message_search_completed(self):
        data = {"query": "  Cancer   Research ", "maxResults": "10"}
        response = self.rpc("SendMessage", {"message": self.message(data=data)})
        self.assertNotIn("error", response)
        task = response["result"]["task"]
        self.assertEqual(task["status"]["state"], "TASK_STATE_COMPLETED")
        self.assertEqual(len(task["artifacts"]), 1)
        artifact = task["artifacts"][0]
        payload = artifact["parts"][0]["data"]
        self.assertEqual(payload["skill"], "cdc.search_datasets")
        self.assertEqual(payload["count"], len(FIXTURE_ROWS))
        self.assertEqual(payload["items"], FIXTURE_ROWS)
        self.assertEqual(payload["source"], PRODUCT_URL)
        expected_input = {"query": "Cancer Research", "maxResults": 10}
        self.assertEqual(payload["input"], expected_input)
        self.assertIn(PRODUCT_URL, artifact["parts"][1]["text"])
        self.assertEqual([m["role"] for m in task["history"]], ["ROLE_USER", "ROLE_AGENT"])
        self.assertEqual(task["status"]["message"]["role"], "ROLE_AGENT")
        self.assertEqual(self.last_actor_input(), expected_input)

    def test_send_message_text_intent(self):
        response = self.rpc(
            "SendMessage",
            {"message": self.message(text="Search CDC for cancer datasets, maxResults 5")},
        )
        self.assertNotIn("error", response)
        task = response["result"]["task"]
        self.assertEqual(task["status"]["state"], "TASK_STATE_COMPLETED")
        payload = task["artifacts"][0]["parts"][0]["data"]
        self.assertEqual(payload["skill"], "cdc.search_datasets")
        self.assertEqual(
            self.last_actor_input(),
            {"query": "cancer", "maxResults": 5},
        )

        response = self.rpc(
            "SendMessage",
            {"message": self.message(text="Find 25 diabetes datasets")},
        )
        self.assertNotIn("error", response)
        self.assertEqual(
            self.last_actor_input(),
            {"query": "diabetes", "maxResults": 25},
        )

        response = self.rpc(
            "SendMessage",
            {"message": self.message(text="List public health datasets for vaccination")},
        )
        self.assertNotIn("error", response)
        self.assertEqual(
            self.last_actor_input(),
            {"query": "vaccination", "maxResults": 3},
        )

        response = self.rpc(
            "SendMessage",
            {"message": self.message(text="query: health maxResults 10")},
        )
        self.assertNotIn("error", response)
        self.assertEqual(
            self.last_actor_input(),
            {"query": "health", "maxResults": 10},
        )

    def test_send_message_default_input(self):
        response = self.rpc("SendMessage", {"message": self.message(data={})})
        self.assertNotIn("error", response)
        task = response["result"]["task"]
        self.assertEqual(task["status"]["state"], "TASK_STATE_COMPLETED")
        payload = task["artifacts"][0]["parts"][0]["data"]
        self.assertEqual(payload["skill"], "cdc.search_datasets")
        self.assertEqual(self.last_actor_input(), DEFAULT_INPUT)

        response = self.rpc("SendMessage", {"message": self.message(text="List datasets")})
        self.assertNotIn("error", response)
        self.assertEqual(self.last_actor_input(), DEFAULT_INPUT)

    def test_send_message_summary_skill(self):
        response = self.rpc(
            "SendMessage",
            {
                "message": self.message(
                    data={"skill": "cdc.dataset_summary", "query": "health", "maxResults": 15}
                )
            },
        )
        self.assertNotIn("error", response)
        task = response["result"]["task"]
        self.assertEqual(task["status"]["state"], "TASK_STATE_COMPLETED")
        payload = task["artifacts"][0]["parts"][0]["data"]
        summary = payload["summary"]
        self.assertEqual(summary["dataset_count"], 4)
        self.assertEqual(summary["unique_dataset_count"], 4)
        self.assertEqual(summary["category_count"], 3)
        self.assertEqual(
            summary["by_category"],
            {
                "500 Cities & Places": 2,
                "Cancer Research Citation Search": 1,
                "National Center for Health Statistics": 1,
            },
        )
        self.assertEqual(summary["by_type"], {"dataset": 3, "chart": 1})
        self.assertEqual(summary["by_domain"], {"data.cdc.gov": 4})
        self.assertEqual(summary["with_description_count"], 2)
        self.assertEqual(summary["with_updated_at_count"], 3)
        self.assertEqual(summary["with_page_views_count"], 3)
        self.assertEqual(summary["with_tags_count"], 3)
        self.assertEqual(summary["with_permalink_count"], 3)
        self.assertEqual(summary["tag_count"], 8)
        self.assertEqual(
            summary["top_tags"],
            {
                "health": 2,
                "cancer": 1,
                "chronic disease": 1,
                "county": 1,
                "mortality": 1,
                "places": 1,
                "prevalence": 1,
                "weekly": 1,
            },
        )
        self.assertEqual(summary["page_views_total"], 1452485)
        self.assertEqual(summary["page_views_average"], 484161.7)
        self.assertEqual(summary["page_views_median"], 232623)
        self.assertEqual(summary["page_views_max"], 1169862)
        self.assertEqual(
            [item["dataset_id"] for item in summary["top_datasets_by_page_views"]],
            ["muzy-jte6", "swc5-untb", "abcd-1234"],
        )
        self.assertEqual(summary["top_datasets_by_page_views"][0]["page_views"], 1169862)
        self.assertIn("returned rows", summary["note"])
        self.assertIn("no figure is estimated", summary["note"])
        text = task["artifacts"][0]["parts"][1]["text"]
        self.assertIn("Summary of 4 dataset row(s) (4 unique dataset(s), 3 category(ies))", text)
        self.assertIn("average 484161.7", text)
        self.assertIn("By category: 500 Cities & Places (2)", text)
        self.assertIn("By type: dataset (3), chart (1)", text)
        self.assertIn("Top tags: health (2)", text)
        self.assertIn("Top datasets by page views: muzy-jte6 (1169862)", text)
        self.assertIn("data.cdc.gov", text)
        self.assertIn(PRODUCT_URL, text)

    def test_send_message_summary_from_text(self):
        response = self.rpc(
            "SendMessage",
            {"message": self.message(text="Summarize CDC datasets for cancer")},
        )
        self.assertNotIn("error", response)
        task = response["result"]["task"]
        self.assertEqual(task["status"]["state"], "TASK_STATE_COMPLETED")
        payload = task["artifacts"][0]["parts"][0]["data"]
        self.assertEqual(payload["skill"], "cdc.dataset_summary")
        self.assertEqual(
            self.last_actor_input(),
            {"query": "cancer", "maxResults": 3},
        )

        response = self.rpc(
            "SendMessage",
            {"message": self.message(text="Dataset stats for health, maxResults 15")},
        )
        self.assertNotIn("error", response)
        payload = response["result"]["task"]["artifacts"][0]["parts"][0]["data"]
        self.assertEqual(payload["skill"], "cdc.dataset_summary")
        self.assertEqual(
            self.last_actor_input(),
            {"query": "health", "maxResults": 15},
        )

    def test_accepts_wrapped_input_and_arguments(self):
        response = self.rpc(
            "SendMessage",
            {
                "message": self.message(
                    data={"skill": "cdc.search_datasets", "input": {"query": "cancer", "maxResults": 7}}
                )
            },
        )
        self.assertNotIn("error", response)
        self.assertEqual(
            self.last_actor_input(),
            {"query": "cancer", "maxResults": 7},
        )

        response = self.rpc(
            "SendMessage",
            {
                "message": self.message(
                    data={"arguments": {"query": "health", "maxResults": "10"}}
                )
            },
        )
        self.assertNotIn("error", response)
        self.assertEqual(
            self.last_actor_input(),
            {"query": "health", "maxResults": 10},
        )

    def test_invalid_params_errors(self):
        cases = [
            {"maxResults": -1},
            {"maxResults": 1001},
            {"maxResults": True},
            {"maxResults": 3.5},
            {"maxResults": "abc"},
            {"query": 123},
            {"query": "x" * 201},
            {"query": "bad\x00query"},
            {"unknown": 1},
            {"skill": "cdc.nope"},
        ]
        for data in cases:
            response = self.rpc("SendMessage", {"message": self.message(data=data)})
            self.assertEqual(response["error"]["code"], -32602, data)
            self.assertEqual(response["error"]["data"][0]["reason"], "INVALID_PARAMS")

    def test_invalid_message_shapes(self):
        response = self.rpc("SendMessage", {})
        self.assertEqual(response["error"]["code"], -32602)
        response = self.rpc(
            "SendMessage", {"message": {"messageId": "m1", "role": "ROLE_AGENT", "parts": [{"text": "hi"}]}}
        )
        self.assertEqual(response["error"]["code"], -32602)
        response = self.rpc("SendMessage", {"message": {"messageId": "m2", "role": "ROLE_USER", "parts": []}})
        self.assertEqual(response["error"]["code"], -32602)

    def test_task_lifecycle_and_listing(self):
        context_id = "ctx-lifecycle-1"
        sent = self.rpc(
            "SendMessage",
            {"message": self.message(data={"maxResults": 3}, context_id=context_id)},
        )
        task = sent["result"]["task"]
        task_id = task["id"]
        got = self.rpc("GetTask", {"id": task_id})
        self.assertEqual(got["result"]["id"], task_id)
        self.assertEqual(got["result"]["contextId"], context_id)
        self.assertEqual(got["result"]["status"]["state"], "TASK_STATE_COMPLETED")
        listed = self.rpc("ListTasks", {"contextId": context_id, "pageSize": 10, "includeArtifacts": False})
        result = listed["result"]
        self.assertEqual(result["totalSize"], 1)
        self.assertEqual(result["tasks"][0]["id"], task_id)
        self.assertNotIn("artifacts", result["tasks"][0])
        filtered = self.rpc("ListTasks", {"contextId": context_id, "status": "TASK_STATE_COMPLETED"})
        self.assertEqual(filtered["result"]["totalSize"], 1)
        filtered = self.rpc("ListTasks", {"contextId": context_id, "status": "TASK_STATE_FAILED"})
        self.assertEqual(filtered["result"]["totalSize"], 0)

    def test_get_and_cancel_unknown_and_terminal(self):
        missing = self.rpc("GetTask", {"id": "nope"})
        self.assertEqual(missing["error"]["code"], -32001)
        self.assertEqual(missing["error"]["data"][0]["reason"], "TASK_NOT_FOUND")
        cancel_missing = self.rpc("CancelTask", {"id": "nope"})
        self.assertEqual(cancel_missing["error"]["code"], -32001)
        sent = self.rpc("SendMessage", {"message": self.message(data={"maxResults": 3})})
        task_id = sent["result"]["task"]["id"]
        cancel_done = self.rpc("CancelTask", {"id": task_id})
        self.assertEqual(cancel_done["error"]["code"], -32002)
        self.assertEqual(cancel_done["error"]["data"][0]["reason"], "TASK_NOT_CANCELABLE")

    def test_unknown_method_and_unsupported_capabilities(self):
        response = self.rpc("NopeMethod", {})
        self.assertEqual(response["error"]["code"], -32601)
        for method in ("SendStreamingMessage", "SubscribeToTask", "GetExtendedAgentCard"):
            response = self.rpc(method, {})
            self.assertEqual(response["error"]["code"], -32004, method)
            self.assertEqual(response["error"]["data"][0]["reason"], "UNSUPPORTED_OPERATION")
        response = self.rpc("CreateTaskPushNotificationConfig", {})
        self.assertEqual(response["error"]["code"], -32003)

    def test_version_header(self):
        response = self.rpc("ListTasks", {}, headers={"A2A-Version": "0.3"})
        self.assertEqual(response["error"]["code"], -32009)
        response = self.rpc("ListTasks", {}, headers={"A2A-Version": "1.0"})
        self.assertNotIn("error", response)

    def test_return_immediately_and_cancel(self):
        response = self.rpc(
            "SendMessage",
            {
                "message": self.message(data={"query": SLOW_QUERY, "maxResults": 3}),
                "configuration": {"returnImmediately": True},
            },
        )
        task = response["result"]["task"]
        task_id = task["id"]
        self.assertIn(task["status"]["state"], ("TASK_STATE_SUBMITTED", "TASK_STATE_WORKING"))
        deadline = time.time() + 3
        while time.time() < deadline:
            with self.mock.lock:
                if self.mock.actor_inputs and self.mock.actor_inputs[-1].get("query") == SLOW_QUERY:
                    break
            time.sleep(0.01)
        canceled = self.rpc("CancelTask", {"id": task_id})
        self.assertEqual(canceled["result"]["status"]["state"], "TASK_STATE_CANCELED")
        deadline = time.time() + 3
        while time.time() < deadline and not self.mock.aborts:
            time.sleep(0.01)
        self.assertTrue(self.mock.aborts)
        got = self.rpc("GetTask", {"id": task_id})
        self.assertEqual(got["result"]["status"]["state"], "TASK_STATE_CANCELED")

    def test_return_immediately_completes(self):
        response = self.rpc(
            "SendMessage",
            {
                "message": self.message(data={"maxResults": 4}),
                "configuration": {"returnImmediately": True},
            },
        )
        task_id = response["result"]["task"]["id"]
        deadline = time.time() + 3
        state = None
        got = None
        while time.time() < deadline:
            got = self.rpc("GetTask", {"id": task_id})
            state = got["result"]["status"]["state"]
            if state in ("TASK_STATE_COMPLETED", "TASK_STATE_FAILED"):
                break
            time.sleep(0.02)
        self.assertEqual(state, "TASK_STATE_COMPLETED")
        self.assertEqual(got["result"]["artifacts"][0]["parts"][0]["data"]["count"], len(FIXTURE_ROWS))

    def test_actor_failure_becomes_failed_task(self):
        response = self.rpc("SendMessage", {"message": self.message(data={"query": FAILURE_QUERY})})
        task = response["result"]["task"]
        self.assertEqual(task["status"]["state"], "TASK_STATE_FAILED")
        self.assertIn("FAILED", task["status"]["message"]["parts"][0]["text"])
        self.assertEqual(task["artifacts"], [])

    def test_empty_actor_run_fails_task_with_message(self):
        response = self.rpc("SendMessage", {"message": self.message(data={"query": EMPTY_QUERY})})
        self.assertNotIn("error", response)
        task = response["result"]["task"]
        self.assertEqual(task["status"]["state"], "TASK_STATE_FAILED")
        text = task["status"]["message"]["parts"][0]["text"]
        self.assertIn("no matching records", text)
        self.assertEqual(task["artifacts"], [])

    def test_marker_row_run_completes_with_zero_rows(self):
        response = self.rpc("SendMessage", {"message": self.message(data={"query": MARKER_QUERY})})
        self.assertNotIn("error", response)
        task = response["result"]["task"]
        self.assertEqual(task["status"]["state"], "TASK_STATE_COMPLETED")
        payload = task["artifacts"][0]["parts"][0]["data"]
        self.assertEqual(payload["count"], 0)
        self.assertEqual(payload["items"], [])
        self.assertTrue(payload["runId"])
        self.assertIn("found no results", payload["note"])
        text = task["artifacts"][0]["parts"][1]["text"]
        self.assertIn("no dataset rows", text)
        self.assertIn(PRODUCT_URL, text)

        response = self.rpc(
            "SendMessage",
            {"message": self.message(data={"skill": "cdc.dataset_summary", "query": MARKER_QUERY})},
        )
        task = response["result"]["task"]
        self.assertEqual(task["status"]["state"], "TASK_STATE_COMPLETED")
        payload = task["artifacts"][0]["parts"][0]["data"]
        self.assertEqual(payload["summary"]["dataset_count"], 0)
        self.assertEqual(payload["items"], [])

    def test_json_rpc_protocol_errors(self):
        status, _, body = request(self.base + "/a2a", "POST", raw="{not json")
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(body)["error"]["code"], -32700)
        status, _, body = request(self.base + "/a2a", "POST", {"jsonrpc": "1.0", "id": 1, "method": "ListTasks"})
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(body)["error"]["code"], -32600)
        status, _, body = request(self.base + "/a2a", "POST", [])
        self.assertEqual(json.loads(body)["error"]["code"], -32600)

    def test_batch_requests(self):
        batch = [
            {"jsonrpc": "2.0", "id": 1, "method": "ListTasks", "params": {"pageSize": 5}},
            {"jsonrpc": "2.0", "id": 2, "method": "GetTask", "params": {"id": "missing"}},
        ]
        status, _, body = request(self.base + "/a2a", "POST", batch)
        self.assertEqual(status, 200)
        results = json.loads(body)
        self.assertEqual(len(results), 2)
        self.assertIn("result", results[0])
        self.assertEqual(results[1]["error"]["code"], -32001)

    def test_notification_returns_no_content(self):
        status, _, body = request(
            self.base + "/a2a",
            "POST",
            {"jsonrpc": "2.0", "method": "ListTasks", "params": {}},
        )
        self.assertEqual(status, 204)
        self.assertEqual(body, b"")

    def test_task_history_length_and_pagination(self):
        context_id = "ctx-page-1"
        ids = []
        for idx in range(3):
            sent = self.rpc(
                "SendMessage",
                {
                    "message": self.message(
                        data={"maxResults": idx + 1}, context_id=context_id
                    )
                },
            )
            ids.append(sent["result"]["task"]["id"])
        page1 = self.rpc("ListTasks", {"contextId": context_id, "pageSize": 2})
        self.assertEqual(len(page1["result"]["tasks"]), 2)
        self.assertEqual(page1["result"]["totalSize"], 3)
        self.assertTrue(page1["result"]["nextPageToken"])
        page2 = self.rpc(
            "ListTasks", {"contextId": context_id, "pageSize": 2, "pageToken": page1["result"]["nextPageToken"]}
        )
        self.assertEqual(len(page2["result"]["tasks"]), 1)
        self.assertEqual(page2["result"]["nextPageToken"], "")
        got = self.rpc("GetTask", {"id": ids[0], "historyLength": 1})
        self.assertEqual(len(got["result"]["history"]), 1)
        got = self.rpc("GetTask", {"id": ids[0], "historyLength": 0})
        self.assertNotIn("history", got["result"])


class AuthAndConfigTests(unittest.TestCase):
    def setUp(self):
        self.mock = MockApify(("127.0.0.1", 0))
        self.mock_thread = threading.Thread(target=self.mock.serve_forever, daemon=True)
        self.mock_thread.start()
        self.mock_url = f"http://127.0.0.1:{self.mock.server_address[1]}"
        self.httpds = []

    def tearDown(self):
        for httpd in self.httpds:
            httpd.shutdown()
            httpd.server_close()
        self.mock.shutdown()
        self.mock.server_close()

    def make_server(self, token="test-token", bearer_token=""):
        client = server.ApifyClient(
            token=token,
            base_url=self.mock_url,
            actor="benthepythondev~cdc-data-catalog-scraper",
            timeout=5,
            poll_interval=0.01,
        )
        httpd = server.create_server("127.0.0.1", 0, client=client, public_url="", bearer_token=bearer_token)
        self.httpds.append(httpd)
        thread = threading.Thread(target=httpd.serve_forever, daemon=True)
        thread.start()
        return httpd, f"http://127.0.0.1:{httpd.server_address[1]}"

    def test_bearer_token_protects_rpc_and_card_declares_scheme(self):
        httpd, base = self.make_server(bearer_token="s3cret")
        message = {"messageId": "m1", "role": "ROLE_USER", "parts": [{"data": {"maxResults": 3}}]}
        payload = {"jsonrpc": "2.0", "id": 1, "method": "SendMessage", "params": {"message": message}}
        status, _, _ = request(base + "/a2a", "POST", payload)
        self.assertEqual(status, 401)
        status, _, _ = request(base + "/a2a", "POST", payload, {"Authorization": "Bearer wrong"})
        self.assertEqual(status, 401)
        status, _, body = request(base + "/a2a", "POST", payload, {"Authorization": "Bearer s3cret"})
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(body)["result"]["task"]["status"]["state"], "TASK_STATE_COMPLETED")
        status, _, card_body = request(base + "/.well-known/agent-card.json")
        self.assertEqual(status, 200)
        card = json.loads(card_body)
        self.assertIn("bearerAuth", card["securitySchemes"])
        self.assertEqual(card["securitySchemes"]["bearerAuth"]["httpAuthSecurityScheme"]["scheme"], "Bearer")
        self.assertEqual(card["securityRequirements"], [{"schemes": {"bearerAuth": {"list": []}}}])

    def test_missing_apify_token_fails_task_with_actionable_message(self):
        _, base = self.make_server(token="")
        message = {"messageId": "m1", "role": "ROLE_USER", "parts": [{"data": {"maxResults": 3}}]}
        status, _, body = request(
            base + "/a2a", "POST", {"jsonrpc": "2.0", "id": 1, "method": "SendMessage", "params": {"message": message}}
        )
        self.assertEqual(status, 200)
        task = json.loads(body)["result"]["task"]
        self.assertEqual(task["status"]["state"], "TASK_STATE_FAILED")
        self.assertIn("APIFY_TOKEN", task["status"]["message"]["parts"][0]["text"])

    def test_bad_apify_token_is_failed_not_crash(self):
        _, base = self.make_server(token="wrong-token")
        message = {"messageId": "m1", "role": "ROLE_USER", "parts": [{"data": {"maxResults": 3}}]}
        status, _, body = request(
            base + "/a2a", "POST", {"jsonrpc": "2.0", "id": 1, "method": "SendMessage", "params": {"message": message}}
        )
        self.assertEqual(status, 200)
        task = json.loads(body)["result"]["task"]
        self.assertEqual(task["status"]["state"], "TASK_STATE_FAILED")
        self.assertIn("401", task["status"]["message"]["parts"][0]["text"])


class HelperTests(unittest.TestCase):
    def test_build_actor_input_defaults_and_validation(self):
        self.assertEqual(server.build_actor_input({}), DEFAULT_INPUT)
        self.assertEqual(
            server.build_actor_input({"query": "  cancer   research ", "maxResults": "10"}),
            {"query": "cancer research", "maxResults": 10},
        )
        self.assertEqual(
            server.build_actor_input({"query": None, "maxResults": None}),
            DEFAULT_INPUT,
        )
        self.assertEqual(server.build_actor_input({"query": ""}), DEFAULT_INPUT)
        self.assertEqual(server.build_actor_input({"query": "   "}), DEFAULT_INPUT)
        self.assertEqual(server.build_actor_input({"query": "x" * 200})["query"], "x" * 200)
        for bad in (
            {"maxResults": -1},
            {"maxResults": 1001},
            {"maxResults": True},
            {"maxResults": 3.5},
            {"maxResults": "abc"},
            {"query": 123},
            {"query": ["health"]},
            {"query": "x" * 201},
            {"query": "bad\x00query"},
            {"unknown": 1},
        ):
            with self.assertRaises(server.InvalidParams):
                server.build_actor_input(bad)

    def test_parse_text_extracts_terms_and_limits(self):
        self.assertEqual(
            server._parse_text("Search CDC for cancer datasets, maxResults 5"),
            {"query": "cancer", "maxResults": 5},
        )
        self.assertEqual(
            server._parse_text("Find 25 diabetes datasets"),
            {"query": "diabetes", "maxResults": 25},
        )
        self.assertEqual(
            server._parse_text("List public health datasets for vaccination"),
            {"query": "vaccination"},
        )
        self.assertEqual(
            server._parse_text("query: health maxResults 10"),
            {"query": "health", "maxResults": 10},
        )
        self.assertEqual(
            server._parse_text("Top 10 cancer datasets"),
            {"query": "cancer", "maxResults": 10},
        )
        self.assertEqual(
            server._parse_text("Dataset stats for health, maxResults 15"),
            {"query": "health", "maxResults": 15},
        )
        self.assertEqual(server._parse_text("List datasets"), {})
        self.assertEqual(server._parse_text("Search CDC"), {})

    def test_wants_summary(self):
        self.assertTrue(server._wants_summary("Summarize CDC datasets for cancer"))
        self.assertTrue(server._wants_summary("Dataset stats for health"))
        self.assertTrue(server._wants_summary("What is the category breakdown?"))
        self.assertTrue(server._wants_summary("How many datasets came back?"))
        self.assertFalse(server._wants_summary("Find cancer datasets"))
        self.assertFalse(server._wants_summary("Search CDC for diabetes datasets"))

    def test_summarize_datasets_handles_empty_and_malformed_rows(self):
        summary = server.summarize_datasets([{"status": "no_results", "message": "no rows"}])
        self.assertEqual(summary["dataset_count"], 0)
        self.assertEqual(summary["unique_dataset_count"], 0)
        self.assertEqual(summary["category_count"], 0)
        self.assertEqual(summary["by_category"], {})
        self.assertEqual(summary["by_type"], {})
        self.assertEqual(summary["by_domain"], {})
        self.assertEqual(summary["with_description_count"], 0)
        self.assertEqual(summary["with_updated_at_count"], 0)
        self.assertEqual(summary["with_page_views_count"], 0)
        self.assertEqual(summary["with_tags_count"], 0)
        self.assertEqual(summary["with_permalink_count"], 0)
        self.assertEqual(summary["tag_count"], 0)
        self.assertEqual(summary["top_tags"], {})
        self.assertIsNone(summary["page_views_average"])
        self.assertIsNone(summary["page_views_median"])
        self.assertIsNone(summary["page_views_max"])
        self.assertEqual(summary["page_views_total"], 0)
        self.assertEqual(summary["top_datasets_by_page_views"], [])

        summary = server.summarize_datasets(
            [
                "not a row",
                {"status": "no_results", "message": "x"},
                {
                    "dataset_id": "AAA-1111",
                    "name": "Alpha",
                    "description": "desc",
                    "type": "dataset",
                    "updated_at": "2026-01-01T00:00:00Z",
                    "page_views": 10,
                    "domain": "data.cdc.gov",
                    "category": "Health",
                    "tags": ["a", "b"],
                    "permalink": "https://data.cdc.gov/d/aaa-1111",
                },
                {
                    "dataset_id": "bbb-2222",
                    "name": "Beta",
                    "description": "",
                    "type": "chart",
                    "updated_at": None,
                    "page_views": None,
                    "domain": "data.cdc.gov",
                    "category": "Health",
                    "tags": [],
                    "permalink": None,
                },
                {
                    "dataset_id": "aaa-1111",
                    "name": "Alpha again",
                    "page_views": 30,
                    "tags": "not-a-list",
                    "domain": "other.gov",
                },
            ]
        )
        self.assertEqual(summary["dataset_count"], 3)
        self.assertEqual(summary["unique_dataset_count"], 2)
        self.assertEqual(summary["category_count"], 2)
        self.assertEqual(summary["by_category"], {"Health": 2, "unknown": 1})
        self.assertEqual(summary["by_type"], {"chart": 1, "dataset": 1, "unknown": 1})
        self.assertEqual(summary["by_domain"], {"data.cdc.gov": 2, "other.gov": 1})
        self.assertEqual(summary["with_description_count"], 1)
        self.assertEqual(summary["with_updated_at_count"], 1)
        self.assertEqual(summary["with_page_views_count"], 2)
        self.assertEqual(summary["with_tags_count"], 1)
        self.assertEqual(summary["with_permalink_count"], 1)
        self.assertEqual(summary["tag_count"], 2)
        self.assertEqual(summary["top_tags"], {"a": 1, "b": 1})
        self.assertEqual(summary["page_views_total"], 40)
        self.assertEqual(summary["page_views_average"], 20.0)
        self.assertEqual(summary["page_views_median"], 20.0)
        self.assertEqual(summary["page_views_max"], 30)
        self.assertEqual(len(summary["top_datasets_by_page_views"]), 1)
        self.assertEqual([item["page_views"] for item in summary["top_datasets_by_page_views"]], [30])

    def test_dataset_rows_drops_markers_and_empty_rows(self):
        rows = server._dataset_rows(
            [
                {"status": "no_results", "message": "x"},
                "bad",
                {"dataset_id": "a1"},
                {"dataset_id": "  "},
                {"name": "no id"},
                {"dataset_id": " b2 ", "page_views": 5},
            ]
        )
        self.assertEqual(len(rows), 2)
        self.assertEqual([row["dataset_id"] for row in rows], ["a1", " b2 "])

    def test_validate_card(self):
        card = json.loads((ROOT / "agent-card.json").read_text(encoding="utf-8"))
        self.assertEqual(generate_card.validate_card(card), [])
        broken = json.loads(json.dumps(card))
        broken["supportedInterfaces"][0]["protocolBinding"] = "REST"
        broken["skills"] = []
        errors = generate_card.validate_card(broken)
        self.assertTrue(any("protocolBinding" in e for e in errors))
        self.assertTrue(any("skills" in e for e in errors))


if __name__ == "__main__":
    unittest.main()
