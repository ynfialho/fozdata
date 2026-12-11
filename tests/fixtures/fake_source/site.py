import threading
from collections.abc import Generator
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import ClassVar

from lume_cli.verify.context import WebSite

HTML = (
    "<!doctype html><html lang='pt-BR'><head><title>Lumescope vendeu R$ 1,00</title>"
    "<meta name='description' content='vendeu R$ 1,00'></head>"
    "<body><h1>Lumescope vendeu R$ 1,00</h1></body></html>"
)
BARE = "<!doctype html><html><head></head><body>bare</body></html>"
MISSING = 404


class Handler(BaseHTTPRequestHandler):
    pages: ClassVar[dict[str, str]] = {"/": HTML, "/bare": BARE}

    def do_GET(self) -> None:
        body = self.pages.get(self.path)
        status = 200 if body is not None else MISSING
        payload = (body or "<html><body>missing</body></html>").encode()
        self.send_response(status)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def log_message(self, format: str, *args: object) -> None:
        return None


class StaticSite:
    def __init__(self, base_url: str) -> None:
        self.base_url = base_url


@contextmanager
def static_site() -> Generator[WebSite]:
    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield StaticSite(f"http://127.0.0.1:{server.server_address[1]}")
    finally:
        server.shutdown()
        server.server_close()
        thread.join()
