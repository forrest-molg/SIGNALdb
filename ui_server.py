import logging
import time
from pathlib import Path
from starlette.applications import Starlette
from starlette.middleware.base import BaseHTTPMiddleware
from starlette.requests import Request
from starlette.responses import FileResponse
from starlette.staticfiles import StaticFiles
from starlette.routing import Mount, Route

DIST_DIR = Path.home() / "signalui" / "dist"
INDEX_HTML = DIST_DIR / "index.html"

log = logging.getLogger("signaldb.ui")
logging.basicConfig(level=logging.DEBUG,
    format="%(asctime)s [%(levelname)-8s] %(message)s")

_NO_CACHE = {"Cache-Control": "no-cache, no-store, must-revalidate",
             "Pragma": "no-cache", "Expires": "0"}

class AccessLogMiddleware(BaseHTTPMiddleware):
    async def dispatch(self, request, call_next):
        t0 = time.perf_counter()
        response = await call_next(request)
        log.debug("%s %s %s %.1fms", request.method, request.url.path,
                  response.status_code, (time.perf_counter() - t0)*1000)
        return response

async def serve_index(request: Request) -> FileResponse:
    return FileResponse(INDEX_HTML, headers=_NO_CACHE)

app = Starlette(routes=[
    Route("/", serve_index),
    Route("/index.html", serve_index),
    Mount("/", app=StaticFiles(directory=str(DIST_DIR))),
])
app.add_middleware(AccessLogMiddleware)
