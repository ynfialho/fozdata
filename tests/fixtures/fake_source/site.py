import threading
from collections.abc import Generator
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import ClassVar
from urllib.parse import parse_qs, quote, urlsplit

from lume_cli.verify.context import WebSite

HTML = (
    "<!doctype html><html lang='pt-BR'><head><title>Lumescope vendeu R$ 1,00</title>"
    "<meta name='description' content='vendeu R$ 1,00'></head>"
    "<body><h1>Lumescope vendeu R$ 1,00</h1></body></html>"
)
BARE = "<!doctype html><html><head></head><body>bare</body></html>"
PRIVATE = "<!doctype html><html><head></head><body>private</body></html>"
LOGIN = (
    "<!doctype html><html><head><title>Entrar</title></head><body>"
    "<form method='post' action='/entrar'>"
    "<input name='usuario'><input name='senha' type='password'>"
    "<button type='submit'>Entrar</button></form></body></html>"
)
CREDENTIALS = ("ana", "senha-de-teste")
COOKIE = "lume_session=ok"
MISSING = 404


class Handler(BaseHTTPRequestHandler):
    pages: ClassVar[dict[str, str]] = {"/": HTML, "/bare": BARE, "/entrar": LOGIN}

    def reply(self, status: int, body: str, headers: dict[str, str]) -> None:
        payload = body.encode()
        self.send_response(status)
        for name, value in headers.items():
            self.send_header(name, value)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def origin(self) -> str:
        return f"http://{self.headers.get('Host', '')}"

    def do_GET(self) -> None:
        path = urlsplit(self.path).path
        if path == "/privado":
            if COOKIE in (self.headers.get("Cookie") or ""):
                self.reply(200, PRIVATE, {})
            else:
                self.reply(
                    307,
                    "",
                    {"Location": f"{self.origin()}/entrar?next={quote(path, safe='')}"},
                )
            return
        body = self.pages.get(path)
        status = 200 if body is not None else MISSING
        self.reply(status, body or "<html><body>missing</body></html>", {})

    def do_POST(self) -> None:
        length = int(self.headers.get("Content-Length") or 0)
        form = parse_qs(self.rfile.read(length).decode())
        sent = (form.get("usuario", [""])[0], form.get("senha", [""])[0])
        if sent == CREDENTIALS:
            self.reply(303, "", {"Location": "/", "Set-Cookie": f"{COOKIE}; Path=/"})
        else:
            self.reply(303, "", {"Location": "/entrar?erro=credenciais"})

    def log_message(self, format: str, *args: object) -> None:
        return None


class StaticSite:
    def __init__(
        self, base_url: str, credentials: tuple[str, str] | None = None
    ) -> None:
        self.base_url = base_url
        self.credentials = credentials


@contextmanager
def static_site(credentials: tuple[str, str] | None = None) -> Generator[WebSite]:
    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield StaticSite(f"http://127.0.0.1:{server.server_address[1]}", credentials)
    finally:
        server.shutdown()
        server.server_close()
        thread.join()
