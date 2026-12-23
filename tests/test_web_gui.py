"""Tests for the zero-dependency Smart Retail DB interactive Web GUI."""
import json
import tempfile
import threading
import unittest
import urllib.request

from smartdb.web_gui import create_server


class WebGUITest(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.server, self.state = create_server(self._tmp.name, host="127.0.0.1", port=0)
        self.port = self.server.server_address[1]
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.addCleanup(self._stop)

    def _stop(self):
        self.server.shutdown()
        self.server.server_close()
        self.state.close()

    def _get(self, path: str) -> bytes:
        with urllib.request.urlopen(f"http://127.0.0.1:{self.port}{path}", timeout=5) as resp:
            return resp.read()

    def _post(self, path: str, payload: dict) -> dict:
        req = urllib.request.Request(
            f"http://127.0.0.1:{self.port}{path}",
            data=json.dumps(payload).encode("utf-8"),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=10) as resp:
            return json.loads(resp.read().decode("utf-8"))

    def test_index_html_and_overview(self):
        html = self._get("/").decode("utf-8")
        self.assertIn("Smart Retail DB", html)
        overview = json.loads(self._get("/api/overview").decode("utf-8"))
        self.assertIn("buffer", overview)
        self.assertGreaterEqual(len(overview["products"]), 8)

    def test_sql_and_explain_endpoint(self):
        res = self._post(
            "/api/sql",
            {"sql": "SELECT product_id, name FROM Products WHERE product_id = 1", "optimized": True},
        )
        self.assertEqual(res["row_count"], 1)
        self.assertIn("IndexLookup", res["explain_tree"])

    def test_order_commit_and_insufficient_stock_rollback(self):
        ok = self._post("/api/order", {"customer_id": 1, "product_id": 2, "qty": 1})
        self.assertTrue(ok["ok"])
        bad = self._post("/api/order", {"customer_id": 1, "product_id": 2, "qty": 999})
        self.assertFalse(bad["ok"])
        self.assertTrue(bad["rolled_back"])

    def test_vector_search_and_maintenance_endpoints(self):
        vec = self._post("/api/vector", {"query": "wireless mouse", "k": 2, "mode": "ann"})
        self.assertEqual(len(vec["results"]), 2)
        self.assertGreaterEqual(vec["recall"], 0.5)
        ckpt = self._post("/api/checkpoint", {})
        self.assertIn("LSN", ckpt["message"])
        vac = self._post("/api/vacuum", {})
        self.assertIn("vacuum", vac["message"].lower())


if __name__ == "__main__":
    unittest.main()
