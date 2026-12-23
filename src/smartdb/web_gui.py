"""Zero-dependency local Web GUI for Smart Retail DB (M1-M6 + Bonus M7).

Launch with:
    python -m smartdb.web_gui
or:
    smartdb-gui
"""
from __future__ import annotations

import argparse
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import tempfile
import threading
import time
import urllib.parse
import webbrowser
from typing import Any

from .ann import HashTextEmbedder, IVFIndex
from .engine import SmartRetailDB
from .retail import InsufficientStockError, RetailStore
from .txn import Isolation
from .vector import VectorStore

_REPO_ROOT = Path(__file__).resolve().parents[2]
_CHARTS_DIR = _REPO_ROOT / "benchmarks" / "results" / "charts"

_SAMPLE_PRODUCTS = [
    (1, "Wireless Ergonomic Mouse", "Peripherals", 29.99, 15, "wireless ergonomic optical mouse silent clicks usb receiver"),
    (2, "Mechanical RGB Keyboard", "Peripherals", 74.50, 10, "mechanical tactile keyboard backlit rgb gaming typing"),
    (3, "USB-C Docking Hub", "Accessories", 45.00, 8, "usb-c multiport hub hdmi ethernet power delivery laptop"),
    (4, "27-inch 4K IPS Monitor", "Displays", 329.00, 5, "4k uhd ips monitor color accurate usb-c display"),
    (5, "Noise Cancelling Headphones", "Audio", 149.99, 12, "wireless over-ear anc noise cancelling bluetooth headphones"),
    (6, "Extended Desk Mousepad", "Accessories", 19.50, 25, "large stitched cloth gaming mousepad desk mat"),
    (7, "1080p Streaming Webcam", "Peripherals", 59.00, 9, "full hd webcam autofocus microphone video calls streaming"),
    (8, "Studio Condenser Microphone", "Audio", 89.00, 7, "usb condenser microphone podcast voice recording cardioid"),
]

_SAMPLE_CUSTOMERS = [
    (1, "Alice Johnson", "alice@example.com", "North"),
    (2, "Bob Smith", "bob@example.com", "South"),
    (3, "Clara Chen", "clara@example.com", "East"),
]


class SmartDBGuiState:
    """Thread-safe holder for the live demo database, RetailStore, and IVF vector index."""

    def __init__(self, db_dir: str | Path, *, buffer_frames: int = 16, policy: str = "LRU"):
        self.lock = threading.RLock()
        self.db_dir = Path(db_dir)
        self.db = SmartRetailDB(self.db_dir, buffer_frames=buffer_frames, replacement_policy=policy)
        self.store = RetailStore(self.db, layout="row")
        self.embedder = HashTextEmbedder(dim=32)
        self.vstore = VectorStore(self.db, "ProductVectors", dim=32)
        self.ann: IVFIndex | None = None
        self._next_order_id = 1001
        self._seed_if_empty()

    def _seed_if_empty(self) -> None:
        if not self.db.execute("SELECT product_id FROM Products"):
            for pid, name, cat, price, stock, desc in _SAMPLE_PRODUCTS:
                self.store.create_product(pid, name, cat, price, stock)
                vec = self.embedder.embed(f"{name} {cat} {desc}")
                self.vstore.add(
                    f"p-{pid}",
                    vec,
                    {"product_id": pid, "name": name, "category": cat, "price": price},
                )
        if not self.db.execute("SELECT customer_id FROM Customers"):
            for cid, name, email, region in _SAMPLE_CUSTOMERS:
                self.store.create_customer(cid, name, email, region)
        if not self.db.execute("SELECT order_id FROM Orders"):
            self.store.place_order(1001, 1, [(1, 2), (6, 1)])
            self._next_order_id = 1002
        else:
            existing = [int(r["order_id"]) for r in self.db.execute("SELECT order_id FROM Orders")]
            self._next_order_id = max(existing, default=1000) + 1
        self.ann = IVFIndex(self.vstore, n_lists=4, seed=42)
        self.ann.build()
        self.db.checkpoint()

    def overview(self) -> dict[str, Any]:
        with self.lock:
            tables = []
            for name in self.db.list_tables():
                tbl = self.db.tables[name]
                rows = self.db.execute(f"SELECT * FROM {name}")
                tables.append(
                    {
                        "name": name,
                        "layout": tbl.layout,
                        "row_count": len(rows),
                        "columns": list(tbl.fields),
                        "indexes": self.db.index_manager.indexed_fields(name),
                    }
                )
            charts = (
                sorted(p.name for p in _CHARTS_DIR.glob("*.svg"))
                if _CHARTS_DIR.exists()
                else []
            )
            return {
                "db_dir": str(self.db_dir),
                "buffer": self.db.buffer_stats(),
                "tables": tables,
                "products": self.store.product_inventory(),
                "customers": self.db.execute("SELECT customer_id, name, region FROM Customers"),
                "orders": self.db.execute("SELECT order_id, customer_id, order_date, total_amount FROM Orders"),
                "charts": charts,
                "wal_flushed_lsn": self.db.txn.wal.flushed_lsn,
            }

    def run_sql(self, sql: str, *, optimized: bool = True, vectorized: bool = False) -> dict[str, Any]:
        with self.lock:
            t0 = time.perf_counter()
            if optimized:
                report = self.db.execute_optimized(sql)
                rows = report.result.rows
                plan_str = report.optimization.selected.plan_type
            else:
                res = self.db.execute_result(sql, vectorized=vectorized)
                rows = res.rows
                plan_str = res.plan
            elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 3)
            tree = self.db.explain(sql, format="tree")
            return {
                "rows": rows,
                "row_count": len(rows),
                "elapsed_ms": elapsed_ms,
                "plan_summary": plan_str,
                "explain_tree": tree,
                "buffer": self.db.buffer_stats(),
            }

    def place_order(
        self, customer_id: int, product_id: int, qty: int, isolation: str = "REPEATABLE READ"
    ) -> dict[str, Any]:
        with self.lock:
            oid = self._next_order_id
            try:
                order = self.store.place_order(
                    oid,
                    int(customer_id),
                    [(int(product_id), int(qty))],
                    isolation=Isolation.parse(isolation),
                )
                self._next_order_id += 1
                return {"ok": True, "order": order, "message": f"Order #{oid} committed (${order['total_amount']:.2f})"}
            except InsufficientStockError as exc:
                return {"ok": False, "rolled_back": True, "message": f"Transaction rolled back: {exc}"}

    def run_vector_search(self, query_text: str, k: int = 3, category: str = "", mode: str = "ann") -> dict[str, Any]:
        with self.lock:
            t0 = time.perf_counter()
            qvec = self.embedder.embed(query_text)
            embed_ms = round((time.perf_counter() - t0) * 1000.0, 3)

            where = "category = ?" if category else None
            params = [category] if category else None

            t1 = time.perf_counter()
            exact = self.vstore.search(qvec, k=k, metric="cosine", where=where, params=params)
            exact_ms = round((time.perf_counter() - t1) * 1000.0, 3)

            if mode == "ann" and self.ann is not None:
                t2 = time.perf_counter()
                results = self.ann.search(qvec, k=k, n_probe=2, where=where, params=params)
                search_ms = round((time.perf_counter() - t2) * 1000.0, 3)
            else:
                results = exact
                search_ms = exact_ms

            exact_ids = {r.record_id for r in exact}
            got_ids = {r.record_id for r in results}
            recall = round(len(exact_ids & got_ids) / max(1, len(exact_ids)), 3)
            return {
                "mode": mode,
                "embed_ms": embed_ms,
                "search_ms": search_ms,
                "recall": recall,
                "results": [r.to_dict() for r in results],
            }

    def run_crash_demo(self) -> dict[str, Any]:
        from workloads.retail_order_txn import run_crash_recovery_demo

        return run_crash_recovery_demo()

    def run_distributed_demo(self) -> dict[str, Any]:
        from workloads.final_demo import demo_m5_m6_raft_and_vectors, demo_m5_m6_two_phase_commit

        return {
            "raft_and_vectors": demo_m5_m6_raft_and_vectors(),
            "two_phase_commit": demo_m5_m6_two_phase_commit(),
        }

    def close(self) -> None:
        with self.lock:
            self.db.close()


_HTML_PAGE = """<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8" />
<meta name="viewport" content="width=device-width,initial-scale=1" />
<title>Smart Retail DB — Interactive Studio</title>
<style>
  :root{--bg:#0f172a;--panel:#1e293b;--border:#334155;--text:#f1f5f9;--muted:#94a3b8;--accent:#38bdf8;--ok:#22c55e;--warn:#f59e0b;--err:#ef4444}
  *{box-sizing:border-box}
  body{margin:0;font-family:system-ui,-apple-system,Segoe UI,Roboto,sans-serif;background:var(--bg);color:var(--text)}
  header{display:flex;align-items:center;justify-content:space-between;padding:14px 24px;background:#020617;border-bottom:1px solid var(--border)}
  header h1{margin:0;font-size:18px;letter-spacing:.2px}
  header span{font-size:12px;color:var(--muted)}
  .stats-bar{display:flex;gap:16px;flex-wrap:wrap;padding:10px 24px;background:#111827;border-bottom:1px solid var(--border);font-size:12px}
  .stat{background:var(--panel);padding:5px 10px;border-radius:6px;border:1px solid var(--border)}
  .stat b{color:var(--accent)}
  nav{display:flex;gap:6px;padding:12px 24px 0;border-bottom:1px solid var(--border);background:#0b1220;flex-wrap:wrap}
  nav button{background:transparent;color:var(--muted);border:none;border-bottom:2px solid transparent;padding:10px 14px;cursor:pointer;font-size:13px;font-weight:600}
  nav button.active{color:var(--accent);border-bottom-color:var(--accent)}
  main{max-width:1200px;margin:0 auto;padding:20px 24px}
  .tab{display:none}.tab.active{display:block}
  .grid{display:grid;grid-template-columns:1fr 1fr;gap:16px}
  @media(max-width:900px){.grid{grid-template-columns:1fr}}
  .card{background:var(--panel);border:1px solid var(--border);border-radius:10px;padding:16px;margin-bottom:16px}
  .card h2{margin:0 0 10px;font-size:15px;color:#e2e8f0}
  textarea,input,select{width:100%;background:#0f172a;color:var(--text);border:1px solid var(--border);border-radius:6px;padding:8px 10px;font-family:ui-monospace,Consolas,monospace;font-size:13px}
  .row{display:flex;gap:10px;align-items:center;flex-wrap:wrap;margin:10px 0}
  .btn{background:var(--accent);color:#020617;border:none;border-radius:6px;padding:8px 14px;font-weight:700;cursor:pointer;font-size:13px}
  .btn.sec{background:#334155;color:var(--text)}
  .btn.warn{background:var(--warn);color:#020617}
  .btn:hover{opacity:.9}
  pre{background:#020617;border:1px solid var(--border);border-radius:6px;padding:12px;overflow:auto;font-size:12px;line-height:1.45;margin:8px 0 0}
  table{width:100%;border-collapse:collapse;font-size:13px;margin-top:8px}
  th,td{text-align:left;padding:7px 10px;border-bottom:1px solid var(--border)}
  th{color:var(--accent);font-weight:600;background:#0f172a}
  .pill{display:inline-block;padding:2px 8px;border-radius:999px;font-size:11px;font-weight:700}
  .ok{background:#14532d;color:#86efac}.err{background:#7f1d1d;color:#fca5a5}
  .chart-box{background:#fff;border-radius:8px;padding:10px;margin-bottom:14px;overflow:auto}
  .chart-box img{max-width:100%;display:block}
</style>
</head>
<body>
<header>
  <h1>Smart Retail DB — Interactive Studio</h1>
  <span>CSAI 302 Custom DBMS (M1–M6 + Bonus M7 · Zero Dependencies)</span>
</header>
<div class="stats-bar" id="statsBar">Loading engine stats...</div>
<nav>
  <button class="active" onclick="showTab('sql',this)">SQL &amp; EXPLAIN (M1–M3)</button>
  <button onclick="showTab('txn',this)">Orders, MVCC &amp; ARIES (M4/M6)</button>
  <button onclick="showTab('vec',this)">Vector &amp; Hybrid Search (M5/M7)</button>
  <button onclick="showTab('dist',this)">Raft &amp; 2PC Distributed (M5/M6)</button>
  <button onclick="showTab('charts',this)">Benchmark Charts (M1–M7)</button>
</nav>
<main>
  <!-- TAB 1: SQL -->
  <section id="tab-sql" class="tab active">
    <div class="card">
      <h2>SQL Query Console</h2>
      <div class="row">
        <button class="btn sec" onclick="setSql('SELECT product_id, name, category, price FROM Products')">All Products</button>
        <button class="btn sec" onclick="setSql('SELECT product_id, name, price FROM Products WHERE price >= 50')">Price &gt;= 50</button>
        <button class="btn sec" onclick="setSql('SELECT Orders.order_id, Customers.name, Orders.total_amount FROM Orders INNER JOIN Customers ON Orders.customer_id = Customers.customer_id')">JOIN Orders + Customers</button>
        <button class="btn sec" onclick="setSql('SELECT Products.name, Inventory.stock FROM Products INNER JOIN Inventory ON Products.product_id = Inventory.product_id WHERE Inventory.stock <= 10')">Low Stock JOIN</button>
      </div>
      <textarea id="sqlInput" rows="3">SELECT Orders.order_id, Customers.name, Orders.total_amount FROM Orders INNER JOIN Customers ON Orders.customer_id = Customers.customer_id</textarea>
      <div class="row">
        <button class="btn" onclick="runSql()">Run Query</button>
        <label style="font-size:13px"><input type="checkbox" id="optChk" checked style="width:auto"> Cost-Based Optimizer</label>
        <label style="font-size:13px"><input type="checkbox" id="vecChk" style="width:auto"> Vectorized</label>
        <span id="sqlMeta" style="font-size:12px;color:var(--muted)"></span>
      </div>
      <div id="sqlTable"></div>
      <h2 style="margin-top:14px">EXPLAIN Query Plan</h2>
      <pre id="explainBox">Run a query to inspect the optimizer's execution tree.</pre>
    </div>
    <div class="card">
      <h2>Tables &amp; Indexes</h2>
      <div id="tablesList"></div>
    </div>
  </section>

  <!-- TAB 2: TRANSACTIONS & ARIES -->
  <section id="tab-txn" class="tab">
    <div class="grid">
      <div class="card">
        <h2>Place Atomic Retail Order (M4 / M6)</h2>
        <div class="row">
          <div style="flex:1"><label>Customer</label><select id="custSel"></select></div>
          <div style="flex:1"><label>Product</label><select id="prodSel"></select></div>
        </div>
        <div class="row">
          <div style="flex:1"><label>Quantity</label><input id="qtyIn" type="number" value="2" min="1"></div>
          <div style="flex:1"><label>Isolation</label>
            <select id="isoSel">
              <option>REPEATABLE READ</option>
              <option>READ COMMITTED</option>
              <option>SERIALIZABLE</option>
            </select>
          </div>
        </div>
        <div class="row">
          <button class="btn" onclick="placeOrder()">Place Order (Commit / Rollback)</button>
          <button class="btn sec" onclick="doAction('/api/checkpoint')">Checkpoint</button>
          <button class="btn sec" onclick="doAction('/api/vacuum')">Vacuum MVCC</button>
        </div>
        <div id="orderMsg" style="margin-top:8px;font-size:13px"></div>
        <div id="invTable"></div>
      </div>
      <div class="card">
        <h2>ARIES Crash-Recovery Simulator (M4)</h2>
        <p style="font-size:13px;color:var(--muted);margin-top:0">
          Commits Order #1 (3 units), starts Order #2 (4 units), flushes dirty pages (STEAL), injects a crash <b>before commit</b>, then reopens the DB with ARIES Analysis → Redo → Undo.
        </p>
        <button class="btn warn" onclick="runCrash()">Inject Crash &amp; Recover with ARIES</button>
        <pre id="crashOut">Click the button to run a live crash-recovery test.</pre>
      </div>
    </div>
  </section>

  <!-- TAB 3: VECTOR & HYBRID SEARCH -->
  <section id="tab-vec" class="tab">
    <div class="card">
      <h2>Semantic &amp; Hybrid Product Search (M5 Exact + Bonus M7 IVF-Flat ANN)</h2>
      <div class="row">
        <div style="flex:2"><label>Search query</label><input id="vecQuery" value="wireless ergonomic mouse"></div>
        <div style="flex:1"><label>Category filter</label>
          <select id="vecCat">
            <option value="">All Categories</option>
            <option>Peripherals</option><option>Accessories</option><option>Audio</option><option>Displays</option>
          </select>
        </div>
        <div style="width:90px"><label>Top-k</label><input id="vecK" type="number" value="3" min="1" max="8"></div>
        <div style="width:140px"><label>Engine</label>
          <select id="vecMode"><option value="ann">IVF-Flat ANN (M7)</option><option value="exact">Exact Scan (M5)</option></select>
        </div>
      </div>
      <button class="btn" onclick="runVector()">Search Products</button>
      <span id="vecMeta" style="margin-left:12px;font-size:12px;color:var(--muted)"></span>
      <div id="vecTable"></div>
    </div>
  </section>

  <!-- TAB 4: DISTRIBUTED -->
  <section id="tab-dist" class="tab">
    <div class="card">
      <h2>Distributed Layer: Raft Failover, 2PC Crash Recovery &amp; Sharded Vectors (M5 / M6)</h2>
      <p style="font-size:13px;color:var(--muted);margin-top:0">
        Runs a live multi-node cluster: triggers Raft leader failover, verifies SQL reads after failover, runs distributed exact top-k vector search, and recovers a crashed Two-Phase Commit coordinator.
      </p>
      <button class="btn" onclick="runDist()">Run Live Distributed &amp; Failover Demo</button>
      <pre id="distOut">Click to execute the distributed cluster scenario.</pre>
    </div>
  </section>

  <!-- TAB 5: CHARTS -->
  <section id="tab-charts" class="tab">
    <div class="card">
      <h2>Committed Benchmark Charts (M1–M7)</h2>
      <div id="chartsGrid"></div>
    </div>
  </section>
</main>
<script>
function showTab(id, btn){
  document.querySelectorAll('.tab').forEach(t=>t.classList.remove('active'));
  document.querySelectorAll('nav button').forEach(b=>b.classList.remove('active'));
  document.getElementById('tab-'+id).classList.add('active');
  btn.classList.add('active');
}
function setSql(q){ document.getElementById('sqlInput').value = q; runSql(); }
function renderTable(rows){
  if(!rows || !rows.length) return '<p style="color:var(--muted);font-size:13px">0 rows returned.</p>';
  const cols = Object.keys(rows[0]);
  return '<table><thead><tr>'+cols.map(c=>'<th>'+c+'</th>').join('')+'</tr></thead><tbody>'+
    rows.map(r=>'<tr>'+cols.map(c=>'<td>'+String(r[c])+'</td>').join('')+'</tr>').join('')+'</tbody></table>';
}
async function api(path, body){
  const res = await fetch(path, body ? {method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(body)} : {});
  const data = await res.json();
  if(!res.ok) throw new Error(data.error || 'Request failed');
  return data;
}
async function refresh(){
  const d = await api('/api/overview');
  const b = d.buffer;
  document.getElementById('statsBar').innerHTML =
    `<div class="stat">Policy: <b>${b.policy}</b></div>`+
    `<div class="stat">Hit Rate: <b>${(b.hit_rate*100).toFixed(1)}%</b> (${b.hits}H / ${b.misses}M)</div>`+
    `<div class="stat">Disk I/O: <b>${b.disk_reads}R / ${b.disk_writes}W</b></div>`+
    `<div class="stat">Evictions: <b>${b.evictions}</b></div>`+
    `<div class="stat">WAL Flushed LSN: <b>${d.wal_flushed_lsn}</b></div>`;
  document.getElementById('tablesList').innerHTML = renderTable(d.tables.map(t=>({
    table:t.name, layout:t.layout, rows:t.row_count, indexes:t.indexes.join(', ')||'—', columns:t.columns.join(', ')
  })));
  document.getElementById('custSel').innerHTML = d.customers.map(c=>`<option value="${c.customer_id}">${c.customer_id} — ${c.name} (${c.region})</option>`).join('');
  document.getElementById('prodSel').innerHTML = d.products.map(p=>`<option value="${p.product_id}">${p.product_id} — ${p.name} ($${p.price}, stock=${p.stock})</option>`).join('');
  document.getElementById('invTable').innerHTML = renderTable(d.products);
  document.getElementById('chartsGrid').innerHTML = d.charts.map(c=>
    `<div class="chart-box"><div style="color:#0f172a;font-size:12px;font-weight:700;margin-bottom:6px">${c}</div><img src="/charts/${c}" alt="${c}"></div>`
  ).join('');
}
async function runSql(){
  try{
    const d = await api('/api/sql', {
      sql: document.getElementById('sqlInput').value,
      optimized: document.getElementById('optChk').checked,
      vectorized: document.getElementById('vecChk').checked
    });
    document.getElementById('sqlMeta').textContent = `${d.row_count} rows · ${d.elapsed_ms} ms · plan=${d.plan_summary}`;
    document.getElementById('sqlTable').innerHTML = renderTable(d.rows);
    document.getElementById('explainBox').textContent = d.explain_tree;
    refresh();
  }catch(e){
    document.getElementById('sqlTable').innerHTML = `<span class="pill err">${e.message}</span>`;
  }
}
async function placeOrder(){
  const d = await api('/api/order', {
    customer_id: Number(document.getElementById('custSel').value),
    product_id: Number(document.getElementById('prodSel').value),
    qty: Number(document.getElementById('qtyIn').value),
    isolation: document.getElementById('isoSel').value
  });
  document.getElementById('orderMsg').innerHTML = `<span class="pill ${d.ok?'ok':'err'}">${d.message}</span>`;
  refresh();
}
async function doAction(url){
  const d = await api(url, {});
  document.getElementById('orderMsg').innerHTML = `<span class="pill ok">${d.message}</span>`;
  refresh();
}
async function runCrash(){
  document.getElementById('crashOut').textContent = 'Injecting crash and running ARIES recovery...';
  const d = await api('/api/crash_demo', {});
  document.getElementById('crashOut').textContent = JSON.stringify(d, null, 2);
}
async function runVector(){
  const d = await api('/api/vector', {
    query: document.getElementById('vecQuery').value,
    category: document.getElementById('vecCat').value,
    k: Number(document.getElementById('vecK').value),
    mode: document.getElementById('vecMode').value
  });
  document.getElementById('vecMeta').textContent = `embed=${d.embed_ms} ms · search=${d.search_ms} ms · Recall@k=${d.recall}`;
  document.getElementById('vecTable').innerHTML = renderTable(d.results.map(r=>({
    id:r.record_id, score:Number(r.score).toFixed(4), name:r.metadata.name, category:r.metadata.category, price:'$'+r.metadata.price
  })));
}
async function runDist(){
  document.getElementById('distOut').textContent = 'Running Raft failover, 2PC crash recovery, and distributed vector search...';
  const d = await api('/api/distributed_demo', {});
  document.getElementById('distOut').textContent = JSON.stringify(d, null, 2);
}
refresh().then(()=>runSql());
</script>
</body>
</html>
"""


def make_handler(state: SmartDBGuiState):
    class Handler(BaseHTTPRequestHandler):
        def _send_json(self, payload: Any, status: int = HTTPStatus.OK) -> None:
            raw = json.dumps(payload, default=str).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def _read_json(self) -> dict[str, Any]:
            length = int(self.headers.get("Content-Length", "0"))
            if length <= 0:
                return {}
            return json.loads(self.rfile.read(length).decode("utf-8"))

        def log_message(self, format: str, *args: Any) -> None:  # pragma: no cover
            return  # keep terminal clean

        def do_GET(self) -> None:
            parsed = urllib.parse.urlparse(self.path).path
            if parsed == "/":
                raw = _HTML_PAGE.encode("utf-8")
                self.send_response(HTTPStatus.OK)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)
                return
            if parsed == "/api/overview":
                self._send_json(state.overview())
                return
            if parsed.startswith("/charts/"):
                name = Path(parsed[len("/charts/"):]).name
                target = _CHARTS_DIR / name
                if target.suffix == ".svg" and target.exists():
                    raw = target.read_bytes()
                    self.send_response(HTTPStatus.OK)
                    self.send_header("Content-Type", "image/svg+xml")
                    self.send_header("Content-Length", str(len(raw)))
                    self.end_headers()
                    self.wfile.write(raw)
                    return
            self._send_json({"error": "Not found"}, status=HTTPStatus.NOT_FOUND)

        def do_POST(self) -> None:
            parsed = urllib.parse.urlparse(self.path).path
            try:
                body = self._read_json()
                if parsed == "/api/sql":
                    self._send_json(
                        state.run_sql(
                            body.get("sql", ""),
                            optimized=bool(body.get("optimized", True)),
                            vectorized=bool(body.get("vectorized", False)),
                        )
                    )
                elif parsed == "/api/order":
                    self._send_json(
                        state.place_order(
                            body["customer_id"],
                            body["product_id"],
                            body["qty"],
                            body.get("isolation", "REPEATABLE READ"),
                        )
                    )
                elif parsed == "/api/checkpoint":
                    with state.lock:
                        lsn = state.db.checkpoint()
                    self._send_json({"message": f"Checkpoint completed at LSN {lsn}"})
                elif parsed == "/api/vacuum":
                    with state.lock:
                        removed = state.db.vacuum()
                    self._send_json({"message": f"MVCC vacuum reclaimed {removed} dead version(s)"})
                elif parsed == "/api/crash_demo":
                    self._send_json(state.run_crash_demo())
                elif parsed == "/api/vector":
                    self._send_json(
                        state.run_vector_search(
                            body.get("query", ""),
                            k=int(body.get("k", 3)),
                            category=str(body.get("category", "")),
                            mode=str(body.get("mode", "ann")),
                        )
                    )
                elif parsed == "/api/distributed_demo":
                    self._send_json(state.run_distributed_demo())
                else:
                    self._send_json({"error": "Not found"}, status=HTTPStatus.NOT_FOUND)
            except Exception as exc:
                self._send_json({"error": str(exc)}, status=HTTPStatus.BAD_REQUEST)

    return Handler


def create_server(
    db_dir: str | Path,
    host: str = "127.0.0.1",
    port: int = 8765,
    buffer_frames: int = 16,
    policy: str = "LRU",
) -> tuple[ThreadingHTTPServer, SmartDBGuiState]:
    state = SmartDBGuiState(db_dir, buffer_frames=buffer_frames, policy=policy)
    server = ThreadingHTTPServer((host, port), make_handler(state))
    return server, state


def main() -> None:
    parser = argparse.ArgumentParser(description="Launch the Smart Retail DB interactive Web GUI.")
    parser.add_argument("--db", type=Path, default=None, help="Database directory (default: temporary demo DB)")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8765)
    parser.add_argument("--buffer-frames", type=int, default=16)
    parser.add_argument("--policy", default="LRU", choices=["LRU", "FIFO"])
    parser.add_argument("--no-browser", action="store_true", help="Do not automatically open the browser")
    args = parser.parse_args()

    tmp_ctx = tempfile.TemporaryDirectory() if args.db is None else None
    db_dir = Path(tmp_ctx.name) if tmp_ctx is not None else args.db
    server, state = create_server(
        db_dir,
        host=args.host,
        port=args.port,
        buffer_frames=args.buffer_frames,
        policy=args.policy,
    )
    url = f"http://{args.host}:{server.server_address[1]}/"
    print(f"Smart Retail DB Studio running at {url}")
    print(f"Database directory: {db_dir}")
    print("Press Ctrl+C to stop.")
    if not args.no_browser:
        webbrowser.open(url)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nShutting down...")
    finally:
        server.server_close()
        state.close()
        if tmp_ctx is not None:
            tmp_ctx.cleanup()


if __name__ == "__main__":
    main()
