"""In-memory and localhost HTTP JSON RPC transports for SmartDB nodes."""
from __future__ import annotations

import json
import threading
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import TYPE_CHECKING, Iterable, Protocol, runtime_checkable

from .protocol import NodeUnavailableError, RPCMessage, RPCResponse

if TYPE_CHECKING:  # pragma: no cover
    from .node import DatabaseNode


@runtime_checkable
class Transport(Protocol):
    """Minimal RPC transport interface used by nodes, routers, Raft, and 2PC."""

    def send(self, target_id: str, message: RPCMessage, timeout: float = 2.0) -> RPCResponse: ...


class InMemoryTransport:
    """Fast local transport with fault-injection helpers (node down, partitions)."""

    def __init__(self) -> None:
        self._nodes: dict[str, DatabaseNode] = {}
        self._offline: set[str] = set()
        self._blocked_pairs: set[tuple[str, str]] = set()
        self._lock = threading.RLock()

    def register(self, node: "DatabaseNode") -> None:
        with self._lock:
            self._nodes[node.node_id] = node

    def stop_node(self, node_id: str) -> None:
        with self._lock:
            self._offline.add(node_id)

    def start_node(self, node_id: str) -> None:
        with self._lock:
            self._offline.discard(node_id)

    def partition(self, group_a: Iterable[str], group_b: Iterable[str]) -> None:
        """Block traffic in both directions between group_a and group_b."""
        set_a, set_b = set(group_a), set(group_b)
        with self._lock:
            for a in set_a:
                for b in set_b:
                    self._blocked_pairs.add((a, b))
                    self._blocked_pairs.add((b, a))

    def heal(self) -> None:
        """Remove all network partitions."""
        with self._lock:
            self._blocked_pairs.clear()

    def send(self, target_id: str, message: RPCMessage, timeout: float = 2.0) -> RPCResponse:
        with self._lock:
            node = self._nodes.get(target_id)
            if node is None:
                raise NodeUnavailableError(f"Unknown node {target_id!r}")
            if target_id in self._offline or not node.running:
                raise NodeUnavailableError(f"Node {target_id!r} is unavailable")
            if (message.sender, target_id) in self._blocked_pairs:
                raise NodeUnavailableError(
                    f"Network partition between {message.sender!r} and {target_id!r}"
                )
        return node.handle_rpc(message)


class HttpNodeServer:
    """Tiny localhost HTTP JSON server exposing a DatabaseNode on POST /rpc."""

    def __init__(self, node: "DatabaseNode", host: str = "127.0.0.1", port: int = 0) -> None:
        self.node = node
        self.host = host
        self._server = ThreadingHTTPServer((host, port), self._make_handler(node))
        self.port = self._server.server_address[1]
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)

    @staticmethod
    def _make_handler(node: "DatabaseNode"):
        class _RPCHandler(BaseHTTPRequestHandler):
            def do_POST(self) -> None:  # noqa: N802
                if self.path != "/rpc":
                    self.send_response(404)
                    self.end_headers()
                    return
                length = int(self.headers.get("Content-Length", "0"))
                raw = self.rfile.read(length)
                try:
                    msg = RPCMessage.from_dict(json.loads(raw.decode("utf-8")))
                    resp = node.handle_rpc(msg)
                    status = 200 if resp.ok else (503 if resp.error_type == "NodeUnavailableError" else 400)
                except Exception as exc:  # pragma: no cover - defensive wire guard
                    resp = RPCResponse(ok=False, error=str(exc), error_type=type(exc).__name__)
                    status = 400
                body = json.dumps(resp.to_dict()).encode("utf-8")
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, format: str, *args) -> None:  # noqa: A002
                return  # keep test output clean

        return _RPCHandler

    @property
    def address(self) -> str:
        return f"http://{self.host}:{self.port}"

    def start(self) -> None:
        self._thread.start()

    def stop(self) -> None:
        self._server.shutdown()
        self._server.server_close()
        self._thread.join(timeout=2.0)


class HttpTransport:
    """Stdlib urllib client sending JSON RPCMessage objects over HTTP."""

    def __init__(self, endpoints: dict[str, str] | None = None) -> None:
        self.endpoints: dict[str, str] = dict(endpoints or {})
        self._opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))

    def register(self, node_id: str, url: str) -> None:
        self.endpoints[node_id] = url.rstrip("/")

    def send(self, target_id: str, message: RPCMessage, timeout: float = 2.0) -> RPCResponse:
        base = self.endpoints.get(target_id)
        if base is None:
            raise NodeUnavailableError(f"Unknown HTTP endpoint for node {target_id!r}")
        data = json.dumps(message.to_dict()).encode("utf-8")
        req = urllib.request.Request(
            f"{base}/rpc",
            data=data,
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        try:
            with self._opener.open(req, timeout=timeout) as resp:
                return RPCResponse.from_dict(json.loads(resp.read().decode("utf-8")))
        except urllib.error.HTTPError as exc:
            try:
                body = exc.read().decode("utf-8")
            finally:
                exc.close()
            if not body:
                raise NodeUnavailableError(f"HTTP {exc.code} from node {target_id!r}") from exc
            parsed = RPCResponse.from_dict(json.loads(body))
            if parsed.error_type == "NodeUnavailableError":
                raise NodeUnavailableError(parsed.error or f"Node {target_id!r} unavailable") from exc
            return parsed
        except (urllib.error.URLError, TimeoutError, OSError) as exc:
            raise NodeUnavailableError(f"Node {target_id!r} unreachable: {exc}") from exc
