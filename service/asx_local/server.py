"""
ASX dashboard service - one always-on process (on Fly.io, or on a PC for testing) that:

  1. runs the daily build each weekday morning (download from ASX, clean, tables, dashboard)
  2. optionally polls ASX every minute during the session ("Today so far", provisional)
  3. serves the dashboard behind a password

Routes
  GET  /                     the dashboard (open to anyone with the link, unless a
                             DASH_PASSWORD secret is set)
  GET  /live.json, /live.js  provisional panel and the build-status banner
  GET  /health               for Fly's checks: timestamps only, no market data, no login

  Admin, for the notebooks on your PC (header X-Upload-Key). The key is made by the app the
  first time a notebook connects (POST /admin/claim) and kept on the data disk; an
  UPLOAD_KEY secret, if set, replaces it (the way to reset a lost key).
  POST /admin/claim          first connection only: returns the new key
  GET  /admin/status         daily build status
  POST /admin/run-now        start a full build now (any time of day)
  GET  /admin/log            the latest build log (?date=yyyymmdd for another day)
  GET  /admin/files          every data file: path, size, modified time
  GET  /admin/files/<path>   download one data file
  POST /admin/upload-tar     add data files (a .tar of paths inside the data folder)
  POST /admin/upload-done    the last batch has been sent: builds may start
  GET  /admin/code           the pipeline/dashboard code the builds run (file hashes)
  POST /admin/code           replace some of those files (a .tar); every .py must compile
  POST /admin/code/undo      go back to the version before the last change
  POST /admin/rebuild-page   rebuild the dashboard page only (no ASX download; any time)

Settings: config.json (PC) or the file named by ASX_CONFIG (Fly: config.fly.json).
Secrets come from environment variables (Fly secrets) or secrets.json on a PC:
  ASX_API_TOKEN (needed), DASH_PASSWORD and UPLOAD_KEY (optional)
"""

import asyncio
import hmac
import ipaddress
import json
import logging
import os
import secrets as _secrets
import tarfile
import tempfile
import time
from contextlib import asynccontextmanager
from datetime import datetime
from pathlib import Path, PurePosixPath
from typing import Optional

from fastapi import Depends, FastAPI, HTTPException, Request
from fastapi.responses import FileResponse, HTMLResponse, JSONResponse, PlainTextResponse
from fastapi.security import HTTPBasic, HTTPBasicCredentials

from .code import CodeStore
from .daily import DailyRunner
from .poller import SYD, Poller

SERVICE_DIR = Path(__file__).resolve().parents[1]
ROOT_DIR = SERVICE_DIR.parent
STATIC = Path(__file__).parent / "static"
NO_STORE = {"Cache-Control": "no-store"}
MAX_TAR_BYTES = 200 * 1024 * 1024
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
log = logging.getLogger("service")


# ------------------------------------------------------------------ config
def secret(name):
    """Environment variable NAME (Fly secrets), else secrets.json in the dashboard folder."""
    val = os.environ.get(name.upper(), "").strip()
    if val:
        return val
    try:
        data = json.loads((ROOT_DIR / "secrets.json").read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return ""
    return str(data.get(name.lower(), "")).strip()


def load_config():
    """The one config file for everything (pipeline and service), flattened for the service."""
    path = Path(os.environ.get("ASX_CONFIG", ROOT_DIR / "config.json"))
    root = json.loads(path.read_text(encoding="utf-8"))
    svc = root.get("service", {})
    data = root["data_dir"]
    out = root.get("output_dir") or str(ROOT_DIR / "dashboard" / "output")
    ssl = root.get("ssl_verify", True)
    return {
        "root_dir": str(ROOT_DIR),
        "service_dir": root.get("state_dir") or str(SERVICE_DIR),   # logs + build status
        "asx_dir": data,
        "dashboard_html": str(Path(out) / "dashboard.html"),
        "publish_to": svc.get("publish_to", ""),
        "provisional_dir": str(Path(data) / "liquidity" / "ticker_history" / "provisional"),
        "host": svc.get("host", "127.0.0.1"),
        "port": svc.get("port", 8050),
        "password": svc.get("password", "") or secret("dash_password"),
        "upload_key": secret("upload_key") or secret("fly_upload_key"),
        "allowed_ips": svc.get("allowed_ips", "") or os.environ.get("ALLOWED_IPS", ""),
        "live_polling": svc.get("live_polling", False),
        "ssl_verify": ssl if isinstance(ssl, bool) else str(ssl),
        "daily": root["daily"],
        "code_dir": root.get("code_dir", ""),
        "email": root.get("email", {}),
    }


CFG = load_config()
DATA = Path(CFG["asx_dir"])
KEY_FILE = Path(CFG["service_dir"]) / "admin_key"

poller = None
runner = None
code_store = CodeStore(CFG["code_dir"], ROOT_DIR) if CFG.get("code_dir") else None


# ------------------------------------------------------------------ background tasks
async def scheduler():
    while True:
        try:
            if runner.due(datetime.now(SYD)):
                log.info("daily build starting")
                result = await asyncio.to_thread(runner.run)
                log.info("daily build finished: %s", result)
        except Exception:
            log.exception("scheduler error")
        await asyncio.sleep(60)


@asynccontextmanager
async def lifespan(app):
    global poller, runner
    DATA.mkdir(parents=True, exist_ok=True)
    tasks = []
    if CFG.get("live_polling"):
        tok = secret("asx_api_token")
        if not tok:
            raise RuntimeError("live_polling is on but there is no ASX_API_TOKEN")
        poller = Poller(tok, CFG["provisional_dir"], verify=CFG["ssl_verify"])
        tasks.append(asyncio.create_task(poller.run()))
    runner = DailyRunner(CFG, poller)
    if code_store:
        log.info("pipeline code: %s", code_store.sync_from_image())
    if runner.status.get("running"):                  # stopped mid-build last time
        runner.status["running"] = False
        runner._save()
    tasks.append(asyncio.create_task(scheduler()))
    yield
    for t in tasks:
        t.cancel()


app = FastAPI(lifespan=lifespan, docs_url=None, redoc_url=None, openapi_url=None)
security = HTTPBasic(auto_error=False, realm="ASX liquidity monitor")

# Optional: only these networks get in (e.g. your agency's outbound address range).
# Fly's proxy puts the visitor's real address in the Fly-Client-IP header.
ALLOWED_NETS = [ipaddress.ip_network(n.strip(), strict=False)
                for n in CFG["allowed_ips"].split(",") if n.strip()]


@app.middleware("http")
async def no_search_engines(request: Request, call_next):
    response = await call_next(request)
    response.headers["X-Robots-Tag"] = "noindex, nofollow"     # keep it out of Google
    return response


@app.get("/robots.txt", response_class=PlainTextResponse)
def robots():
    return "User-agent: *\nDisallow: /\n"


@app.middleware("http")
async def ip_allowlist(request: Request, call_next):
    if ALLOWED_NETS and request.url.path != "/health":
        raw = request.headers.get("Fly-Client-IP") or (request.client.host if request.client else "")
        try:
            ip = ipaddress.ip_address(raw)
            allowed = any(ip in net for net in ALLOWED_NETS)
        except ValueError:
            allowed = False
        if not allowed:
            return JSONResponse({"detail": "Not available from this network"}, status_code=403)
    return await call_next(request)


def login(cred: Optional[HTTPBasicCredentials] = Depends(security)):
    if not CFG.get("password"):              # no password set: open to anyone with the link
        return
    ok = cred is not None and hmac.compare_digest(cred.password.encode(), CFG["password"].encode())
    if not ok:
        raise HTTPException(401, "Password required",
                            headers={"WWW-Authenticate": 'Basic realm="ASX liquidity monitor"'})


def admin_key():
    if CFG.get("upload_key"):
        return CFG["upload_key"]
    try:
        return KEY_FILE.read_text(encoding="utf-8").strip()
    except OSError:
        return ""


def admin(request: Request):
    key = admin_key()
    given = request.headers.get("X-Upload-Key", "")
    if not key or not hmac.compare_digest(given.encode(), key.encode()):
        raise HTTPException(403, "Bad or missing X-Upload-Key")


def _stamp(path):
    try:
        return datetime.fromtimestamp(Path(path).stat().st_mtime, SYD).isoformat(timespec="seconds")
    except OSError:
        return None


# ------------------------------------------------------------------ viewer routes
@app.get("/", response_class=HTMLResponse, dependencies=[Depends(login)])
def dashboard():
    path = Path(CFG["dashboard_html"])
    if not path.exists():
        return HTMLResponse("<p>No dashboard has been built yet. The first one appears after "
                            "the data is uploaded and the next morning build (or Run now).</p>",
                            headers=NO_STORE)
    html = path.read_text(encoding="utf-8")
    tag = '<script src="/live.js" defer></script>'
    i = html.rfind("</body>")
    html = html[:i] + tag + html[i:] if i >= 0 else html + tag
    return HTMLResponse(html, headers=NO_STORE)


@app.get("/live.json", dependencies=[Depends(login)])
def live():
    snap = poller.snapshot if poller else None
    body = snap or {"meta": {"enabled": bool(poller), "last_poll": None}, "contracts": []}
    return JSONResponse({**body, "service": status_body()}, headers=NO_STORE)


@app.get("/live.js", dependencies=[Depends(login)])
def live_js():
    return FileResponse(STATIC / "live.js", media_type="application/javascript", headers=NO_STORE)


def status_body():
    st = dict(runner.status) if runner else {}
    return {"daily_build": st, "live": poller.health() if poller else {"enabled": False}}


@app.get("/status", dependencies=[Depends(login)])
def status():
    return JSONResponse(status_body(), headers=NO_STORE)


@app.get("/health")
def health():
    st = runner.status if runner else {}
    return {"ok": True, "dashboard_built": _stamp(CFG["dashboard_html"]),
            "last_success_date": st.get("last_success_date"), "running": st.get("running")}


async def _start_build():
    if runner.status.get("running"):
        return {"started": False, "reason": "a build is already running"}
    reason = runner.data_reason()          # manual runs: any time (the scripts guard the finals)
    if reason:
        return {"started": False, "reason": reason}
    asyncio.get_running_loop().run_in_executor(None, lambda: runner.run(manual=True))
    return {"started": True, "note": "check the status or the log for progress"}


@app.post("/admin/claim")
def admin_claim():
    """The first notebook to connect gets the admin key; after that this refuses."""
    if admin_key():
        raise HTTPException(409, "This app already has a key")
    KEY_FILE.parent.mkdir(parents=True, exist_ok=True)
    key = _secrets.token_urlsafe(32)
    try:
        fd = os.open(KEY_FILE, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)   # one winner only
    except FileExistsError:
        raise HTTPException(409, "This app already has a key")
    with os.fdopen(fd, "w", encoding="utf-8") as f:
        f.write(key)
    return {"key": key}


@app.post("/run-now", dependencies=[Depends(login)])
async def run_now(request: Request):
    if not ipaddress.ip_address(request.client.host).is_loopback:
        raise HTTPException(403, "Use /admin/run-now with the upload key")
    return await _start_build()


# ------------------------------------------------------------------ admin routes
@app.get("/admin/status", dependencies=[Depends(admin)])
def admin_status():
    return JSONResponse({**status_body(), "dashboard_built": _stamp(CFG["dashboard_html"]),
                         "data_reason": runner.data_reason()}, headers=NO_STORE)


@app.post("/admin/run-now", dependencies=[Depends(admin)])
async def admin_run_now():
    return await _start_build()


@app.get("/admin/log", dependencies=[Depends(admin)])
def admin_log(date: Optional[str] = None, tail: int = 400):
    logs = sorted(runner.log_dir.glob("daily_*.log"))
    if date:
        logs = [p for p in logs if p.stem == f"daily_{date}"]
    if not logs:
        return PlainTextResponse("No build log yet.", headers=NO_STORE)
    lines = logs[-1].read_text(encoding="utf-8", errors="replace").splitlines()
    return PlainTextResponse(f"[{logs[-1].name}]\n" + "\n".join(lines[-tail:]), headers=NO_STORE)


def _safe(rel):
    """A path inside the data folder, or 400."""
    p = PurePosixPath(rel)
    if p.is_absolute() or ".." in p.parts or not p.parts:
        raise HTTPException(400, "Bad path")
    full = (DATA / Path(*p.parts)).resolve()
    if DATA.resolve() not in full.parents:
        raise HTTPException(400, "Bad path")
    return full


@app.get("/admin/files", dependencies=[Depends(admin)])
def admin_files(prefix: str = ""):
    base = _safe(prefix) if prefix else DATA
    out = []
    if base.exists():
        for f in base.rglob("*"):
            if f.is_file() and not f.name.endswith(".tmp"):
                st = f.stat()
                out.append([f.relative_to(DATA).as_posix(), st.st_size, int(st.st_mtime)])
    return JSONResponse({"files": out}, headers=NO_STORE)


@app.get("/admin/files/{rel:path}", dependencies=[Depends(admin)])
def admin_file(rel: str):
    full = _safe(rel)
    if not full.is_file():
        raise HTTPException(404, "No such file")
    return FileResponse(full, media_type="application/octet-stream")


@app.post("/admin/upload-tar", dependencies=[Depends(admin)])
async def admin_upload_tar(request: Request):
    """Unpack a tar of data files into the data folder (file dates kept). Builds wait
    while uploads are coming in, so a build never sees half the data."""
    if runner.status.get("running"):
        raise HTTPException(409, "A build is running - try again in a few minutes")
    runner.hold(minutes=20)
    size = 0
    with tempfile.NamedTemporaryFile(dir=DATA, suffix=".tmp", delete=False) as tmp:
        async for chunk in request.stream():
            size += len(chunk)
            if size > MAX_TAR_BYTES:
                tmp.close()
                os.unlink(tmp.name)
                raise HTTPException(413, "Batch too large")
            tmp.write(chunk)
    try:
        names = await asyncio.to_thread(_extract, Path(tmp.name))
    finally:
        os.unlink(tmp.name)
    return {"ok": True, "files": len(names), "bytes": size}


@app.post("/admin/upload-done", dependencies=[Depends(admin)])
def admin_upload_done():
    """The notebook calls this after the last batch, so builds needn't wait the 20 minutes."""
    runner.hold_until = 0
    return {"ok": True, "data_reason": runner.data_reason()}


@app.post("/admin/rebuild-page", dependencies=[Depends(admin)])
async def admin_rebuild_page():
    if runner.lock.locked():
        return {"started": False, "reason": "a build is running - try again in a few minutes"}
    asyncio.get_running_loop().run_in_executor(None, runner.run_page)
    return {"started": True}


def _need_code_store():
    if not code_store:
        raise HTTPException(400, "This copy runs the code from the folder it was started in")


@app.get("/admin/code", dependencies=[Depends(admin)])
def admin_code():
    _need_code_store()
    return JSONResponse({"source": code_store.source(), "files": code_store.manifest()}, headers=NO_STORE)


@app.post("/admin/code", dependencies=[Depends(admin)])
async def admin_code_publish(request: Request):
    _need_code_store()
    body = await request.body()
    if len(body) > 20 * 1024 * 1024:
        raise HTTPException(413, "Too large for code")
    if not runner.lock.acquire(blocking=False):
        raise HTTPException(409, "A build is running - try again in a few minutes")
    try:
        with tempfile.NamedTemporaryFile(suffix=".tar", delete=False) as tmp:
            tmp.write(body)
        try:
            changed = await asyncio.to_thread(code_store.publish, tmp.name)
        except (ValueError, tarfile.TarError) as e:
            raise HTTPException(400, str(e))
        finally:
            os.unlink(tmp.name)
    finally:
        runner.lock.release()
    return {"ok": True, "changed": changed}


@app.post("/admin/code/undo", dependencies=[Depends(admin)])
def admin_code_undo():
    _need_code_store()
    if not runner.lock.acquire(blocking=False):
        raise HTTPException(409, "A build is running - try again in a few minutes")
    try:
        return {"ok": True, "now": code_store.undo()}
    except ValueError as e:
        raise HTTPException(400, str(e))
    finally:
        runner.lock.release()


def _extract(tar_path):
    with tarfile.open(tar_path) as tf:
        members = [m for m in tf.getmembers() if m.isfile()]
        for m in members:
            _safe(m.name)                                # refuse anything outside the folder
        # "data" filter: no links, devices or absolute paths; file dates are kept
        tf.extractall(DATA, members=members, filter="data")
    return [m.name for m in members]
