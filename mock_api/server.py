"""Mock product REST API + product catalog website (standard library only).

Endpoints
  GET /health                         -> {"status": "ok"}
  GET /api/v1/products?page=1&page_size=20   -> paginated JSON product list
  GET /robots.txt                     -> allows /catalog (scraping is permitted)
  GET /catalog/page/<n>               -> HTML catalog page with ratings & stock

Environment
  MOCK_API_PORT        port to listen on (default 8000)
  MOCK_API_FAIL_RATE   probability [0..1] of returning HTTP 503, used to
                       demonstrate the pipeline's retry handling (default 0)
"""
from __future__ import annotations

import json
import math
import os
import random
import re
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

BASE = Path(__file__).resolve().parent
PRODUCTS = json.loads((BASE / "data" / "products.json").read_text(encoding="utf-8"))
FAIL_RATE = float(os.getenv("MOCK_API_FAIL_RATE", "0"))
ROBOTS = "User-agent: *\nAllow: /catalog\nDisallow: /admin\n"


class Handler(BaseHTTPRequestHandler):
    server_version = "ShopLiteMock/1.0"

    def _send(self, code: int, body: str, ctype: str = "application/json") -> None:
        data = body.encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", f"{ctype}; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self) -> None:  # noqa: N802 (http.server API)
        url = urlparse(self.path)
        if url.path == "/health":
            return self._send(200, json.dumps({"status": "ok"}))
        if url.path == "/robots.txt":
            return self._send(200, ROBOTS, "text/plain")
        if FAIL_RATE and random.random() < FAIL_RATE:
            return self._send(503, json.dumps({"error": "temporarily unavailable"}))

        if url.path == "/api/v1/products":
            qs = parse_qs(url.query)
            page = max(1, int(qs.get("page", ["1"])[0]))
            size = min(100, max(1, int(qs.get("page_size", ["20"])[0])))
            total = len(PRODUCTS)
            items = PRODUCTS[(page - 1) * size: page * size]
            body = {"page": page, "page_size": size, "total": total,
                    "total_pages": math.ceil(total / size), "data": items}
            return self._send(200, json.dumps(body))

        m = re.fullmatch(r"/catalog(?:/page/(\d+))?/?", url.path)
        if m:
            page_file = BASE / "site" / f"catalog_page_{m.group(1) or 1}.html"
            if page_file.exists():
                return self._send(200, page_file.read_text(encoding="utf-8"), "text/html")
        return self._send(404, json.dumps({"error": "not found"}))

    def log_message(self, fmt: str, *args) -> None:  # quieter, single-line logs
        print(f"[mock-api] {self.address_string()} {fmt % args}", flush=True)


def main() -> None:
    port = int(os.getenv("MOCK_API_PORT", "8000"))
    print(f"[mock-api] serving {len(PRODUCTS)} products on :{port}", flush=True)
    ThreadingHTTPServer(("0.0.0.0", port), Handler).serve_forever()


if __name__ == "__main__":
    main()
