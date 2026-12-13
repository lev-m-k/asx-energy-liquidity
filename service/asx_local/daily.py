"""
Daily build runner - your existing pipeline, run by the service each weekday morning.

Runs the steps in config.json in order (by default: run_all_updates, the ticker download,
asx_buckets, then build_dashboard.py), stops at the first failure, and keeps a status file
and a log per day in the service folder.

When it runs
  - weekdays, at or after `run_after` (default 07:45 Sydney, after ASX's 07:30 finals)
  - only between 07:30 and `run_before` (default 15:30). run_all_updates appends every
    date up to today and never goes back, so a run before ASX's 07:30 finals - or after
    today's preliminary end-of-day data appears in the afternoon - would store preliminary
    figures permanently. A day missed entirely is picked up by the next day's run.
  - catch-up: if the PC was off or asleep at 07:45, it runs as soon as the service is next
    running that day
  - retries a failed build every `retry_minutes`, up to `max_attempts` times a day
  - "Run now" in the notebook starts one immediately, at any time of day: the download
    scripts only fetch days whose ASX finals are out (run_all_updates.last_final_date and
    asx_ticker_history.last_final_date), so a manual run can't store preliminary data.
    The 07:30-15:30 window only applies to the automatic schedule.
"""

import json
import logging
import shutil
import smtplib
import subprocess
import sys
import threading
import time
from datetime import datetime, time as dtime
from email.message import EmailMessage
from pathlib import Path

from .poller import SYD

log = logging.getLogger("daily")
FINALS_AT = dtime(7, 30)
LATEST = dtime(15, 30)


class DailyRunner:
    def __init__(self, cfg, poller=None):
        d = cfg["daily"]
        self.asx_dir = Path(cfg["asx_dir"])
        steps = [s for s in d["steps"] if s.get("enabled", True)]
        self.steps = [s for s in steps if not s.get("after_build")]
        self.after_steps = [s for s in steps if s.get("after_build")]   # e.g. upload to Fly
        self.run_after = max(dtime.fromisoformat(d.get("run_after", "07:45")), FINALS_AT)
        self.run_before = min(dtime.fromisoformat(d.get("run_before", "15:30")), LATEST)
        self.retry_minutes = d.get("retry_minutes", 30)
        self.max_attempts = d.get("max_attempts", 3)
        self.enabled = d.get("enabled", True)
        self.dashboard = Path(cfg["dashboard_html"])
        self.publish_to = Path(cfg["publish_to"]) if cfg.get("publish_to") else None
        self.email = cfg.get("email") or {}
        self.poller = poller
        self.root = Path(cfg.get("root_dir") or Path(__file__).resolve().parents[2])
        # On Fly the builds run the code kept on the data disk (see code.py), so it can be
        # updated from the notebooks; {pipeline} and {root}/dashboard point there.
        self.code_root = Path(cfg["code_dir"]) if cfg.get("code_dir") else self.root
        self.page_steps = [s for s in self.steps if s.get("page")]
        # Don't build until these data files exist (on Fly: until your data has been uploaded),
        # so a first build can't start the appended CSVs from scratch.
        self.require_files = [self.asx_dir / f for f in d.get("require_files", [])]
        self.hold_until = 0.0                            # set while data uploads are arriving
        self.log_dir = Path(cfg["service_dir"]) / "logs"
        self.status_path = Path(cfg["service_dir"]) / "daily_status.json"
        self.status = self._load()
        self.lock = threading.Lock()

    # ------------------------------------------------------------- status
    def _load(self):
        try:
            return json.loads(self.status_path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return {"last_success_date": None, "today": None, "attempts": 0,
                    "last_attempt": None, "running": False, "result": None, "steps": []}

    def _save(self):
        self.status_path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.status_path.with_suffix(".tmp")
        tmp.write_text(json.dumps(self.status, indent=1), encoding="utf-8")
        tmp.replace(self.status_path)

    # ------------------------------------------------------------- schedule
    def hold(self, minutes):
        self.hold_until = max(self.hold_until, time.time() + minutes * 60)

    def data_reason(self):
        missing = [str(p.relative_to(self.asx_dir)) for p in self.require_files if not p.exists()]
        if missing:
            return "waiting for the data upload (missing: " + ", ".join(missing) + ")"
        if time.time() < self.hold_until:
            return "data files are being uploaded - builds wait until 20 minutes after the last batch"
        return None

    def due(self, now):
        if not self.enabled or self.status.get("running") or self.data_reason():
            return False
        if now.weekday() >= 5 or not (self.run_after <= now.time() < self.run_before):
            return False
        today = now.date().isoformat()
        if self.status.get("last_success_date") == today:
            return False
        if self.status.get("today") != today:          # first look today: reset the counter
            self.status.update(today=today, attempts=0, last_attempt=None)
        if self.status["attempts"] >= self.max_attempts:
            return False
        last = self.status.get("last_attempt")
        if last:
            mins = (now - datetime.fromisoformat(last)).total_seconds() / 60
            if mins < self.retry_minutes:
                return False
        return True

    def window_reason(self, now):
        if FINALS_AT <= now.time() < self.run_before:
            return None
        return (f"builds only run between 07:30 and {self.run_before:%H:%M} on any day: after ASX's "
                "07:30 finals and before today's preliminary data starts to appear")

    # ------------------------------------------------------------- run
    def run(self, manual=False):
        """Run every step. Blocking; the service calls it in a worker thread."""
        if not self.lock.acquire(blocking=False):
            return {"started": False, "reason": "a build is already running"}
        try:
            now = datetime.now(SYD)
            reason = (None if manual else self.window_reason(now)) or self.data_reason()
            if reason:
                return {"started": False, "reason": reason}
            today = now.date().isoformat()
            if self.status.get("today") != today:
                self.status.update(today=today, attempts=0)
            self.status.update(running=True, attempts=self.status["attempts"] + 1,
                               last_attempt=now.isoformat(timespec="seconds"),
                               result=None, steps=[], manual=manual)
            self._save()
            if self.poller:
                self.poller.paused = True

            self.log_dir.mkdir(parents=True, exist_ok=True)
            log_path = self.log_dir / f"daily_{now:%Y%m%d}.log"
            before = self._mtime(self.dashboard)
            with open(log_path, "a", encoding="utf-8") as lf:
                lf.write(f"\n===== build started {now:%Y-%m-%d %H:%M:%S} "
                         f"(attempt {self.status['attempts']}{', manual' if manual else ''}) =====\n")
                failed = self._run_steps(self.steps, lf)
                updated = self._mtime(self.dashboard) != before
                if failed is None and not updated:
                    failed = "dashboard.html was not updated by the build"
                # A new dashboard is published/uploaded even if a "continue_on_error" step
                # (e.g. the settlement download) failed; the day still counts as failed, so
                # the whole build is retried later and that step gets another go.
                if updated and self.publish_to:
                    try:
                        self.publish_to.parent.mkdir(parents=True, exist_ok=True)
                        shutil.copyfile(self.dashboard, self.publish_to)
                        lf.write(f"\npublished to {self.publish_to}\n")
                    except OSError as e:
                        failed = failed or f"publish failed: {e}"
                if updated and self.after_steps:
                    after_failed = self._run_steps(self.after_steps, lf)
                    failed = failed or after_failed
                ok = failed is None
                lf.write(f"\n===== {'OK' if ok else 'FAILED: ' + failed} =====\n")

            self.status.update(running=False, result="ok" if ok else f"failed: {failed}",
                               log=str(log_path))
            if ok:
                self.status["last_success_date"] = today
            self._save()
            if not ok and self.status["attempts"] >= self.max_attempts:
                self._notify(f"ASX daily build failed {self.status['attempts']} times today: "
                             f"{failed}. Log: {log_path}")
            return {"started": True, "ok": ok, "failed": failed}
        finally:
            if self.poller:
                self.poller.paused = False
            self.status["running"] = False
            self._save()
            self.lock.release()

    def run_page(self):
        """Rebuild the dashboard page only, from the data already on disk: no ASX download,
        so it's allowed at any time. Doesn't count as the day's build."""
        if not self.page_steps:
            return {"started": False, "reason": "no step is marked \"page\": true in the config"}
        if not self.lock.acquire(blocking=False):
            return {"started": False, "reason": "a build is already running"}
        try:
            reason = self.data_reason()
            if reason:
                return {"started": False, "reason": reason}
            now = datetime.now(SYD)
            rec = []
            self.status["page_build"] = {"running": True, "started": now.isoformat(timespec="seconds"),
                                         "result": None, "steps": rec}
            self._save()
            self.log_dir.mkdir(parents=True, exist_ok=True)
            log_path = self.log_dir / f"daily_{now:%Y%m%d}.log"
            with open(log_path, "a", encoding="utf-8") as lf:
                lf.write(f"\n===== page rebuild {now:%Y-%m-%d %H:%M:%S} =====\n")
                failed = self._run_steps(self.page_steps, lf, record=rec)
                lf.write(f"\n===== page rebuild {'OK' if not failed else 'FAILED: ' + failed} =====\n")
            self.status["page_build"].update(running=False, result="ok" if not failed else f"failed: {failed}")
            self._save()
            return {"started": True, "ok": not failed, "failed": failed}
        finally:
            self.status.setdefault("page_build", {})["running"] = False
            self.lock.release()

    def _run_steps(self, steps, lf, record=None):
        """Run steps in order; return the name of the first that fails, else None.
        A failed step stops the rest, unless it has "continue_on_error": true."""
        record = self.status["steps"] if record is None else record
        first_failed = None
        for step in steps:
            cmd = [self._fill(a) for a in step["cmd"]]
            cwd = self._fill(step.get("cwd", "{asx_dir}"))
            t0 = datetime.now(SYD)
            lf.write(f"\n--- {' '.join(cmd)}  (in {cwd})\n")
            lf.flush()
            try:
                rc = subprocess.run(cmd, cwd=cwd, stdout=lf, stderr=subprocess.STDOUT,
                                    timeout=step.get("timeout_minutes", 90) * 60).returncode
            except subprocess.TimeoutExpired:
                rc = "timeout"
            except OSError as e:
                lf.write(f"could not start: {e}\n")
                rc = "could not start"
            secs = round((datetime.now(SYD) - t0).total_seconds())
            record.append({"step": step.get("name", cmd[-1]), "result": rc, "seconds": secs})
            self._save()
            if rc != 0:
                name = step.get("name", " ".join(cmd))
                first_failed = first_failed or name
                if step.get("continue_on_error"):
                    lf.write(f"\n(step '{name}' failed - carrying on; the day will be retried)\n")
                    continue
                return first_failed
        return first_failed

    # ------------------------------------------------------------- helpers
    def _fill(self, s):
        root = self.root
        code = self.code_root
        s = str(s).replace("{pipeline}", str(code / "pipeline")).replace("{root}/dashboard", str(code / "dashboard"))
        return (str(s).replace("{python}", sys.executable).replace("{asx_dir}", str(self.asx_dir))
                .replace("{data_dir}", str(self.asx_dir))
                .replace("{root}", str(root)).replace("{pipeline}", str(root / "pipeline"))
                .replace("{service_dir}", str(root / "service"))
                .replace("{dashboard_html}", str(self.dashboard)))

    @staticmethod
    def _mtime(p):
        try:
            return p.stat().st_mtime
        except OSError:
            return None

    def _notify(self, text):
        log.error(text)
        e = self.email
        if not (e.get("smtp_host") and e.get("to") and e.get("from")):
            return
        try:
            msg = EmailMessage()
            msg["Subject"], msg["From"], msg["To"] = "ASX dashboard: daily build failed", e["from"], e["to"]
            msg.set_content(text)
            with smtplib.SMTP(e["smtp_host"], e.get("smtp_port", 25), timeout=30) as s:
                s.send_message(msg)
        except Exception as ex:  # never let a mail problem break the service
            log.error("could not send the failure email: %s", ex)
