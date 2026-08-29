"""
ReelBatch â€” Local Instagram Reels batch uploader (no official API).
Backend: FastAPI + instagrapi (unofficial private API).
All cache/session/queue data lives in:  E:/reels automation/cache
Run with: start.bat  (or: python app.py)  ->  http://127.0.0.1:8586
"""
import json
import os
import random
import shutil
import threading
import time
import uuid
from datetime import datetime, date
from pathlib import Path

BASE = Path(__file__).resolve().parent          # E:\reels automation
CACHE = BASE / "cache"
UPLOADS = BASE / "uploads"
LOGS = CACHE / "logs"
STATIC = BASE / "static"
SESSION_FILE = CACHE / "ig_session.json"
QUEUE_FILE = CACHE / "queue.json"
SETTINGS_FILE = CACHE / "settings.json"

VIDEO_EXTS = {".mp4", ".mov", ".mkv", ".webm", ".avi", ".m4v"}
SKIP_DIRS = {"cache", "uploads", "static", "__pycache__"}


# ------------------------------------------------------------------ ffmpeg
def _ensure_ffmpeg_on_path() -> None:
    """instagrapi generates reel thumbnails via MoviePy, which needs an
    ffmpeg executable (system-wide, or the one bundled with imageio-ffmpeg
    pointed to via the IMAGEIO_FFMPEG_EXE env var)."""
    try:
        import imageio_ffmpeg  # optional runtime dep
        exe = imageio_ffmpeg.get_ffmpeg_exe()
        os.environ["IMAGEIO_FFMPEG_EXE"] = exe
        os.environ["PATH"] = str(Path(exe).parent) + os.pathsep + os.environ["PATH"]
        print(f"[ReelBatch] using bundled ffmpeg: {exe}")
    except Exception:  # best effort - maybe system ffmpeg exists
        if shutil.which("ffmpeg"):
            os.environ.setdefault("IMAGEIO_FFMPEG_EXE", "ffmpeg")
            print("[ReelBatch] using system ffmpeg")
        else:
            print("[ReelBatch] WARNING: no ffmpeg found; thumbnails will fail. "
                  "Run: pip install imageio-ffmpeg")


_ensure_ffmpeg_on_path()

from fastapi import FastAPI, File, HTTPException, UploadFile  # noqa: E402
from fastapi.responses import FileResponse, StreamingResponse  # noqa: E402
from pydantic import BaseModel  # noqa: E402

from instagrapi import Client  # noqa: E402
from copy import deepcopy  # noqa: E402

from instagrapi.exceptions import (  # noqa: E402
    BadPassword,
    ChallengeRequired,
    ClientError,
    FeedbackRequired,
    TwoFactorRequired,
)


# ------------------------------------------------------------------ helpers
def _now() -> str:
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def _log(line: str) -> None:
    LOGS.mkdir(parents=True, exist_ok=True)
    fname = f"activity_{date.today().isoformat()}.log"
    with open(LOGS / fname, "a", encoding="utf-8") as fh:
        fh.write(f"[{_now()}] {line}\n")


def _read_json(path: Path, default):
    try:
        with open(path, "r", encoding="utf-8") as fh:
            return json.load(fh)
    except Exception:
        return default


def _write_json(path: Path, data) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    with open(tmp, "w", encoding="utf-8") as fh:
        json.dump(data, fh, ensure_ascii=False, indent=2)
    tmp.replace(path)


def _clean_title(stem: str) -> str:
    """Reel title = video filename without extension, whitespace tidied."""
    cleaned = " ".join(stem.replace("_", " ").split())
    return cleaned.strip() or "Untitled Reel"


DEFAULT_SETTINGS = {
    "min_delay": 90,
    "max_delay": 180,
    "daily_cap": 50,
    "concurrent_uploads": 3,
    "dry_run": False,
    "caption_suffix": "",
}

FATAL_MARKERS = (
    "feedback_required", "please_wait", "challenge_required",
    "login_required", "checkpoint", "action_blocked", "spam",
    "rate limit", "not authorized",
)


def _is_fatal(error_text: str) -> bool:
    low = error_text.lower()
    return any(m in low for m in FATAL_MARKERS)



# ------------------------------------------------------------------ manager
class Manager:
    """Holds IG client, queue, settings, worker thread and SSE subscribers."""

    def __init__(self) -> None:
        self.lock = threading.RLock()
        self.client = None
        self.username = None
        self.subscribers: list = []
        self.workers: list = []
        self.active_workers = 0
        self._cap_notice_sent = False
        self.running = False
        self.paused = False
        self.stop_requested = False
        # pending interactive-login state (2FA / challenge). The SAME client
        # instance is kept in memory so device fingerprints stay consistent
        # when the user submits a verification code in a second request.
        self._pending_client = None
        self._pending_last_json = None
        self._pending_kind = None  # "two_factor" | "challenge"
        self.queue: list = self._load_queue()
        self.settings: dict = {**DEFAULT_SETTINGS, **_read_json(SETTINGS_FILE, {})}

    # ---------------- persistence
    def _load_queue(self) -> list:
        data = _read_json(QUEUE_FILE, [])
        for item in data:
            item.setdefault("pending_count", 0)
            item.setdefault("needs_review", False)
            item.setdefault("caption_status", "")  # ok | repaired | blocked
            if item.get("status") == "uploading":
                # crashed mid-upload -> retry later; counts as a re-entry
                item["pending_count"] = int(item.get("pending_count") or 0) + 1
                item["status"] = "pending"
        return data

    def save_queue(self) -> None:
        with self.lock:
            _write_json(QUEUE_FILE, self.queue)

    def save_settings(self) -> None:
        with self.lock:
            _write_json(SETTINGS_FILE, self.settings)

    # ---------------- SSE pub/sub
    def subscribe(self):
        q = queue_module.Queue(maxsize=64)
        with self.lock:
            self.subscribers.append(q)
        return q

    def unsubscribe(self, q) -> None:
        with self.lock:
            if q in self.subscribers:
                self.subscribers.remove(q)

    def broadcast(self, etype: str, **payload) -> None:
        event = {"type": etype, "ts": _now(), **payload}
        for q in list(self.subscribers):
            try:
                q.put_nowait(event)
            except Exception:
                pass

    def snapshot(self) -> dict:
        with self.lock:
            return {
                "logged_in": self.client is not None,
                "username": self.username,
                "worker": {"running": self.running, "paused": self.paused},
                "settings": self.settings,
                "queue": self.queue,
            }

    def emit_state(self) -> None:
        self.broadcast("state", **self.snapshot())

    # ---------------- queue ops
    def add_items(self, paths: list, source: str) -> int:
        added = 0
        with self.lock:
            known = {Path(i["path"]).resolve() for i in self.queue}
            for p in paths:
                p = Path(p)
                try:
                    rp = p.resolve()
                except OSError:
                    continue
                if rp in known or not rp.is_file() or rp.suffix.lower() not in VIDEO_EXTS:
                    continue
                known.add(rp)
                self.queue.append({
                    "id": uuid.uuid4().hex[:12],
                    "path": str(rp),
                    "title": _clean_title(rp.stem),
                    "custom_caption": "",
                    "status": "pending",
                    "error": "",
                    "media_id": "",
                    "post_url": "",
                    "retries": 0,
                    "pending_count": 1,
                    "needs_review": False,
                    "caption_status": "",
                    "source": source,
                    "added_at": _now(),
                    "posted_at": "",
                })
                added += 1
        if added:
            self.save_queue()
            self.emit_state()
        return added

    def posted_today(self) -> int:
        today = date.today().isoformat()
        with self.lock:
            return sum(1 for i in self.queue
                       if i["status"] == "posted" and i["posted_at"].startswith(today))

    # ---------------- review gate (2nd entry into pending)
    def _mark_pending(self, item: dict, error: str = "", announce: bool = True) -> None:
        """Put an item back into the pending lane. The SECOND time this happens
        the reel is flagged needs_review: the worker will skip it until the
        user approves (tick) or skips (x) it from the dashboard."""
        with self.lock:
            item["status"] = "pending"
            if error:
                item["error"] = error[:500]
            item["pending_count"] = int(item.get("pending_count") or 0) + 1
            newly_flagged = False
            if item["pending_count"] >= 2 and not item.get("needs_review"):
                item["needs_review"] = True
                newly_flagged = True
        if announce:
            if newly_flagged:
                self.broadcast("notice",
                               message=f"Review needed: '{item['title']}' entered the "
                                       "queue a 2nd time — approve (✓) or skip (✗) it "
                                       "in the dashboard before it uploads again.")
            self.save_queue()
            self.emit_state()
        else:
            self.save_queue()

    def approve_item(self, item_id: str) -> dict:
        with self.lock:
            item = next((i for i in self.queue if i["id"] == item_id), None)
            if not item or not item.get("needs_review"):
                return {"ok": False, "message": "Item is not awaiting review."}
            item["needs_review"] = False
            item["retries"] = 0
            item["pending_count"] = 0
            item["error"] = ""
        title = item["title"]
        self.save_queue()
        self.emit_state()
        _log(f"review APPROVED by user: {title}")
        return {"ok": True, "message": f"'{title}' approved — queued again."}

    def skip_item(self, item_id: str) -> dict:
        with self.lock:
            item = next((i for i in self.queue if i["id"] == item_id), None)
            if not item:
                return {"ok": False, "message": "Item not found."}
            if item["status"] == "uploading":
                return {"ok": False, "message": "Item is uploading right now."}
            item["status"] = "skipped"
            item["needs_review"] = False
        title = item["title"]
        self.save_queue()
        self.emit_state()
        _log(f"review SKIPPED by user: {title}")
        return {"ok": True, "message": f"'{title}' skipped (will not upload)."}

    # ---------------- concurrent claim (thread-safe)
    def claim_next_item(self):
        """Atomically reserve the next uploadable pending item.
        Returns (item, reason): reason is 'ok' | 'cap' | 'empty'."""
        today = date.today().isoformat()
        with self.lock:
            cap = int(self.settings.get("daily_cap", 50))
            if cap > 0:
                done = sum(1 for i in self.queue if i["status"] == "posted"
                           and i["posted_at"].startswith(today))
                inflight = sum(1 for i in self.queue if i["status"] == "uploading")
                if done + inflight >= cap:
                    return None, "cap"
            # needs_review items are deliberately NOT claimed — they wait
            # for a human tick/x decision in the dashboard.
            item = next((i for i in self.queue
                         if i["status"] == "pending" and not i.get("needs_review")), None)
            if item is None:
                return None, "empty"
            item["status"] = "uploading"
            item["error"] = ""
            return item, "ok"



    # ---------------- instagram login
    def _stash_pending(self, cl, kind: str) -> None:
        with self.lock:
            self._pending_client = cl
            self._pending_last_json = deepcopy(getattr(cl, "last_json", {}) or {})
            self._pending_kind = kind

    def _clear_pending(self) -> None:
        with self.lock:
            self._pending_client = None
            self._pending_last_json = None
            self._pending_kind = None

    def _finish_login(self, cl, username: str) -> dict:
        cl.dump_settings(SESSION_FILE)
        with self.lock:
            self.client = cl
            self.username = username
        self._clear_pending()
        _log(f"login OK: {username} (session cached to {SESSION_FILE.name})")
        self.emit_state()
        return {"ok": True, "message": f"Logged in as {username}"}

    def _new_client(self) -> Client:
        cl = Client()
        cl.delay_range = [1, 3]
        cl.request_timeout = 60
        if SESSION_FILE.exists():
            try:
                cl.load_settings(SESSION_FILE)
                _log("loaded cached session/device for login attempt")
            except Exception:
                pass
        return cl

    def login(self, username: str, password: str, code: str = "") -> dict:
        # Resume a pending interactive login on the SAME client instance so
        # Instagram sees one consistent device fingerprint.
        with self.lock:
            pending = self._pending_client
            kind = self._pending_kind
        if pending is not None and code:
            if kind == "two_factor":
                return self._resume_two_factor(pending, code)
            return self._resume_challenge(pending, code)

        cl = self._new_client()
        try:
            cl.login(username, password, verification_code=code or "")
            return self._finish_login(cl, username)
        except TwoFactorRequired:
            _log("2FA code required by Instagram")
            self._stash_pending(cl, "two_factor")
            return {"ok": False, "two_factor": True, "challenge": False,
                    "message": "Two-factor auth is enabled. Enter the 6-digit code "
                               "from your authenticator app or SMS and submit again."}
        except ChallengeRequired as exc:
            _log(f"challenge required: {exc}")
            self._stash_pending(cl, "challenge")
            return {"ok": False, "two_factor": False, "challenge": True,
                    "message": "Instagram wants to verify it's you. Enter the "
                               "6-digit code it sent to your email/phone and submit "
                               "again (or approve the login in the Instagram app "
                               "first, then retry)."}
        except BadPassword as exc:
            msg = str(exc)
            _log(f"login rejected (BadPassword): {msg}")
            return {"ok": False, "two_factor": False, "challenge": False,
                    "message": "Instagram rejected this login even though it may be "
                               "correct - this is a risk check on a new device/IP. "
                               "Open the Instagram app, confirm any 'Was this you?' "
                               "alert, then retry here. If it still fails, use the "
                               "sessionid login below (most reliable)."}
        except ClientError as exc:
            msg = f"{type(exc).__name__}: {exc}"
            _log(f"login failed: {msg}")
            return {"ok": False, "two_factor": False, "challenge": False,
                    "message": f"Instagram error: {msg}"}
        except Exception as exc:
            msg = f"{type(exc).__name__}: {exc}"
            _log(f"login error: {msg}")
            return {"ok": False, "two_factor": False, "challenge": False,
                    "message": f"Login failed: {msg}"}

    def _resume_two_factor(self, cl, code: str) -> dict:
        try:
            cl.login(cl.username, cl.password, verification_code=code)
            return self._finish_login(cl, cl.username or "")
        except TwoFactorRequired:
            return {"ok": False, "two_factor": True, "challenge": False,
                    "message": "That code was not accepted. Double-check the 6-digit "
                               "code (authenticator codes refresh every 30s)."}
        except Exception as exc:
            msg = f"{type(exc).__name__}: {exc}"
            _log(f"2FA resume failed: {msg}")
            self._clear_pending()
            return {"ok": False, "two_factor": False, "challenge": False,
                    "message": f"2FA verification failed: {msg} - start a fresh login."}

    def _resume_challenge(self, cl, code: str) -> dict:
        def handler(username, choice):
            return code
        cl.challenge_code_handler = handler
        try:
            with self.lock:
                last_json = deepcopy(self._pending_last_json)
            cl.challenge_resolve(last_json)
        except Exception as exc:
            msg = str(exc)
            _log(f"challenge resolve failed: {msg}")
            return {"ok": False, "two_factor": False, "challenge": True,
                    "message": "Automatic verification didn't finish (" + msg[:200] +
                               "). Approve the login inside the Instagram app "
                               "('Was this you?'), then retry the normal login here."}
        try:
            cl.account_info()  # confirm the session actually activated
        except Exception as exc:
            _log(f"post-challenge session check failed: {exc}")
            return {"ok": False, "two_factor": False, "challenge": False,
                    "message": "Verification finished but the session did not "
                               "activate. Please retry the normal login once more."}
        return self._finish_login(cl, cl.username or "")

    def login_sessionid(self, sessionid: str) -> dict:
        """Most reliable path: reuse an existing web-session cookie."""
        sessionid = (sessionid or "").strip().strip('"')
        if not sessionid:
            return {"ok": False, "message": "Paste your sessionid value first."}
        cl = self._new_client()
        try:
            ok = cl.login_by_sessionid(sessionid)
        except Exception as exc:
            msg = f"{type(exc).__name__}: {exc}"
            _log(f"sessionid login failed: {msg}")
            return {"ok": False, "message": f"sessionid login failed: {msg}"}
        if not ok:
            _log("sessionid login: not accepted")
            return {"ok": False, "message": "sessionid was not accepted - it may "
                                            "have expired. Grab a fresh one from "
                                            "your browser cookies."}
        username = ""
        try:
            username = cl.account_info().username
        except Exception:
            username = cl.username or "instagram-user"
        return self._finish_login(cl, username)

    def logout(self) -> None:
        with self.lock:
            self.client = None
            self.username = None
            if SESSION_FILE.exists():
                SESSION_FILE.unlink(missing_ok=True)
        _log("logged out, cached session deleted")
        self.emit_state()

    # ---------------- upload worker (parallel)
    def start_worker(self) -> None:
        with self.lock:
            if self.running:
                return
            if self.client is None:
                raise RuntimeError("Not logged in to Instagram")
            n = max(1, min(10, int(self.settings.get("concurrent_uploads", 3))))
            self.running = True
            self.paused = False
            self.stop_requested = False
            self._cap_notice_sent = False
            self.active_workers = n
            self.workers = []
            for wid in range(n):
                t = threading.Thread(target=self._worker_loop, args=(wid,), daemon=True)
                self.workers.append(t)
                t.start()
        self.emit_state()
        _log(f"upload worker started ({n} parallel lane(s))")

    def pause_worker(self, paused: bool) -> None:
        with self.lock:
            self.paused = paused
        _log("worker paused" if paused else "worker resumed")
        self.emit_state()

    def stop_worker(self) -> None:
        with self.lock:
            self.stop_requested = True

    def _worker_loop(self, lane: int) -> None:
        # Each lane gets its OWN instagrapi client built from the same cached
        # session file, so device fingerprints stay identical while uploads
        # run in parallel without sharing one non-thread-safe client.
        cl = self._new_client()
        try:
            while True:
                if self.stop_requested:
                    break
                if self.paused:
                    time.sleep(1)
                    continue
                item, reason = self.claim_next_item()
                if reason == "cap":
                    with self.lock:
                        already = self._cap_notice_sent
                        self._cap_notice_sent = True
                    if not already:
                        cap = int(self.settings.get("daily_cap", 50))
                        _log(f"daily cap reached ({cap}); all lanes stopping")
                        self.broadcast(
                            "notice",
                            message=f"Daily cap reached ({cap} posted today). "
                                    "Raise the cap to continue.")
                    break
                if item is None:
                    remaining_auto = any(
                        i["status"] == "pending" and not i.get("needs_review")
                        for i in self.queue)
                    if not remaining_auto:
                        _log(f"lane {lane}: nothing left to upload; lane finished "
                             "(items awaiting review are skipped until you decide)")
                    else:
                        # another lane is about to requeue a transient-failed
                        # item; wait briefly instead of exiting early
                        time.sleep(2)
                        continue
                    break
                self._process_item(item, cl)
                with self.lock:
                    more = any(i["status"] == "pending" and not i.get("needs_review")
                               for i in self.queue) \
                           or any(i["status"] == "uploading" for i in self.queue)
                if more and not self.stop_requested:
                    lo = max(1, int(self.settings.get("min_delay", 90)))
                    hi = max(lo, int(self.settings.get("max_delay", 180)))
                    wait = random.randint(lo, hi)
                    self.broadcast("notice",
                                   message=f"Lane {lane + 1}: waiting {wait}s before "
                                           "next upload...")
                    slept = 0
                    while slept < wait and not self.stop_requested:
                        if self.paused:
                            time.sleep(1)
                            continue
                        time.sleep(1)
                        slept += 1
        finally:
            with self.lock:
                self.active_workers -= 1
                if self.active_workers <= 0:
                    self.running = False
                    self.workers = []
                    self.stop_requested = False
            self.emit_state()


    def _caption_for(self, item: dict) -> str:
        suffix = (self.settings.get("caption_suffix") or "").strip()
        base = item.get("custom_caption") or item["title"]
        return f"{base}\n{suffix}" if suffix else base

    @staticmethod
    def _live_caption(cl, media_pk) -> str:
        """Fresh caption text straight from Instagram (no local guessing)."""
        try:
            info = cl.media_info(media_pk)
            return (getattr(info, "caption_text", "") or "").strip()
        except Exception:
            return ""

    def _set_caption_status(self, item, status: str) -> None:
        with self.lock:
            if item.get("caption_status") != status:
                item["caption_status"] = status
        self.save_queue()
        self.emit_state()

    def _ensure_caption(self, cl, media, wanted: str, item=None) -> None:
        """Instagram's private configure endpoint often DROPS the caption of
        newly published reels (well-known unofficial-API behaviour since 2025):
        the reel goes live with no title/hashtags even though the library sent
        them. Fix: detect it and re-apply via media/edit_media — the exact
        endpoint the Instagram app itself uses when you edit a post."""
        try:
            current = (getattr(media, "caption_text", "") or "").strip()
            if not current:
                current = self._live_caption(cl, media.pk)
            wanted_clean = wanted.strip()
            if current == wanted_clean:
                if item is not None:
                    self._set_caption_status(item, "ok")
                return
            if current:
                # Instagram sometimes normalizes newlines/whitespace on the
                # way in - treat the caption as intact when the title part is
                # present, so we don't spam an unnecessary edit request.
                probe = wanted_clean.split("\n", 1)[0][:80]
                if probe and probe in current:
                    if item is not None:
                        self._set_caption_status(item, "ok")
                    return
            _log(f"caption dropped by IG on '{wanted[:60]}...' -> repairing via edit")
            cl.media_edit(media.pk, caption=wanted)
            fixed = self._live_caption(cl, media.pk)
            if fixed == wanted_clean or (fixed and wanted_clean.split("\n", 1)[0][:80] in fixed):
                _log("caption repair OK")
                if item is not None:
                    self._set_caption_status(item, "repaired")
            elif not fixed:
                _log(f"WARN: caption still empty after repair ({fixed[:40]!r})")
                self.broadcast("notice",
                               message="A reel posted WITHOUT its title/hashtags "
                                       "(repair didn't stick). Edit it manually in "
                                       "Instagram or retry.")
        except FeedbackRequired:
            # Instagram content moderation: the reel was published but its
            # caption was stripped AND the media is locked from edits (seen on
            # DMCA-prone / flagged content). Retrying is futile and risky -
            # flag it once for the dashboard instead of hammering the API.
            _log("caption BLOCKED by IG moderation - media locked from edits")
            if item is not None:
                self._set_caption_status(item, "blocked")
            self.broadcast("notice",
                           message="Instagram stripped a reel's title/hashtags and "
                                   "blocked edits on it (content flagged). It's marked "
                                   "🚫 in the queue - retrying won't help.")
        except Exception as exc:
            # never fail an uploaded reel because the caption repair hiccuped
            _log(f"caption repair error (reel already posted): {type(exc).__name__}: {exc}")

    def _process_item(self, item: dict, cl=None) -> None:
        with self.lock:
            item["status"] = "uploading"
            item["error"] = ""
        self.save_queue()
        self.emit_state()
        _log(f"uploading: {item['title']}")

        path = Path(item["path"])
        if not path.is_file():
            self._finish(item, "failed", error="File not found on disk")
            return

        if self.settings.get("dry_run"):
            time.sleep(1.5)  # simulate work so the UI shows the flow
            self._finish(item, "posted", note="DRY RUN (not actually posted)")
            return

        caption = self._caption_for(item)
        try:
            media = cl.clip_upload(path, caption=caption)
            url = f"https://www.instagram.com/reel/{media.code}/"
            self._ensure_caption(cl, media, caption, item=item)
            self._finish(item, "posted", media_id=media.id, post_url=url)
            _log(f"posted OK: {item['title']} -> {url}")
        except Exception as exc:
            err = str(exc)
            _log(f"upload FAILED ({item['title']}): {err}")
            item["retries"] = item.get("retries", 0) + 1
            if not _is_fatal(err) and item["retries"] <= 1:
                self.broadcast("notice", message=f"Transient error on "
                               f"'{item['title']}', retrying in 120s...")
                time.sleep(120)
                # back to pending; a 2nd re-entry flags it for user review
                self._mark_pending(item, error=err)
                return
            self._finish(item, "failed", error=err[:500])
            if _is_fatal(err):
                _log("fatal/risk error -> stopping worker to protect account")
                self.broadcast("notice", message="Instagram signalled a risk/limit "
                                                 "error. Worker stopped to protect "
                                                 "your account.")
                self.stop_requested = True

    def _finish(self, item: dict, status: str, error: str = "",
                media_id: str = "", post_url: str = "", note: str = "") -> None:
        with self.lock:
            item["status"] = status
            item["error"] = error or note
            if status == "posted":
                item["media_id"] = media_id
                item["post_url"] = post_url
                item["posted_at"] = _now()
        self.save_queue()
        self.emit_state()


import queue as queue_module  # noqa: E402  (used by Manager.subscribe)

manager = Manager()

# ------------------------------------------------------------------ fastapi
app = FastAPI(title="ReelBatch", docs_url=None, redoc_url=None)


class LoginBody(BaseModel):
    username: str
    password: str
    code: str | None = None


class SessionLoginBody(BaseModel):
    sessionid: str


class SettingsBody(BaseModel):
    min_delay: int | None = None
    max_delay: int | None = None
    daily_cap: int | None = None
    concurrent_uploads: int | None = None
    dry_run: bool | None = None
    caption_suffix: str | None = None


class CaptionBody(BaseModel):
    id: str
    caption: str


class BulkTitleBody(BaseModel):
    title: str = ""
    mode: str = "replace"  # replace | prefix | append



@app.get("/")
def index():
    return FileResponse(STATIC / "index.html")


@app.get("/api/state")
def state():
    return manager.snapshot()


@app.post("/api/login")
def login(body: LoginBody):
    result = manager.login(body.username, body.password, body.code or "")
    if not result["ok"]:
        raise HTTPException(status_code=401, detail=result)
    return result


@app.post("/api/login-session")
def login_session(body: SessionLoginBody):
    result = manager.login_sessionid(body.sessionid)
    if not result["ok"]:
        raise HTTPException(status_code=401, detail=result)
    return result


@app.post("/api/logout")
def logout():
    manager.stop_worker()
    manager.logout()
    return {"ok": True}


@app.post("/api/upload")
async def upload(files: list[UploadFile] = File(...)):
    UPLOADS.mkdir(parents=True, exist_ok=True)
    saved: list[str] = []
    for up in files:
        name = Path(up.filename or "video.mp4").name  # strip any client paths
        dest = UPLOADS / name
        i = 1
        while dest.exists():
            dest = UPLOADS / f"{dest.stem}_{i}{dest.suffix}"
            i += 1
        with open(dest, "wb") as fh:
            while chunk := await up.read(1024 * 1024):
                fh.write(chunk)
        saved.append(str(dest))
    added = manager.add_items(saved, source="drop")
    return {"ok": True, "received": len(saved), "queued": added}


@app.post("/api/scan")
def scan_folders():
    found: list[str] = []
    for root, dirs, fnames in os.walk(BASE):
        dirs[:] = [d for d in dirs if d.lower() not in SKIP_DIRS]
        for fn in fnames:
            if Path(fn).suffix.lower() in VIDEO_EXTS:
                found.append(str(Path(root) / fn))
    added = manager.add_items(found, source="scan")
    return {"ok": True, "found": len(found), "queued_new": added}


@app.post("/api/queue/start")
def queue_start():
    try:
        manager.start_worker()
    except RuntimeError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    return {"ok": True}


@app.post("/api/queue/pause")
def queue_pause():
    manager.pause_worker(not manager.paused)
    return {"ok": True, "paused": manager.paused}


@app.post("/api/queue/stop")
def queue_stop():
    manager.stop_worker()
    return {"ok": True}


@app.post("/api/queue/retry-failed")
def retry_failed():
    with manager.lock:
        targets = [i for i in manager.queue if i["status"] == "failed"]
    for item in targets:
        item["retries"] = 0
        manager._mark_pending(item)   # 2nd re-entry -> flagged for review
    manager.save_queue()
    manager.emit_state()
    return {"ok": True, "requeued": len(targets),
            "for_review": sum(1 for i in targets if i.get("needs_review"))}


@app.post("/api/queue/approve/{item_id}")
def queue_approve(item_id: str):
    result = manager.approve_item(item_id)
    if not result["ok"]:
        raise HTTPException(status_code=400, detail=result["message"])
    return result


@app.post("/api/queue/skip/{item_id}")
def queue_skip(item_id: str):
    result = manager.skip_item(item_id)
    if not result["ok"]:
        raise HTTPException(status_code=400, detail=result["message"])
    return result


@app.post("/api/queue/clear")
def queue_clear():
    with manager.lock:
        manager.queue = [i for i in manager.queue if i["status"] == "posted"]
    manager.save_queue()
    manager.emit_state()
    return {"ok": True}


@app.delete("/api/queue/item/{item_id}")
def queue_delete(item_id: str):
    with manager.lock:
        if any(i["id"] == item_id and i["status"] == "uploading" for i in manager.queue):
            raise HTTPException(status_code=400, detail="Item is uploading right now")
        manager.queue = [i for i in manager.queue if i["id"] != item_id]
    manager.save_queue()
    manager.emit_state()
    return {"ok": True}


@app.post("/api/queue/caption")
def queue_caption(body: CaptionBody):
    with manager.lock:
        for item in manager.queue:
            if item["id"] == body.id:
                item["custom_caption"] = body.caption
                break
    manager.save_queue()
    manager.emit_state()
    return {"ok": True}


@app.post("/api/queue/bulk-title")
def queue_bulk_title(body: BulkTitleBody):
    """Apply one shared title to EVERY reel that has not been posted yet.
    Modes: replace (override all), prefix / append (around the original
    filename-derived title, which is kept intact so re-running the same
    operation stays idempotent)."""
    mode = (body.mode or "").strip().lower()
    if mode not in ("replace", "prefix", "append"):
        raise HTTPException(status_code=400,
                            detail="mode must be replace | prefix | append")
    text = body.title.strip()
    if mode == "replace" and not text:
        raise HTTPException(status_code=400,
                            detail="Type a title first (or use prefix/append mode).")
    changed = 0
    with manager.lock:
        for item in manager.queue:
            if item["status"] in ("posted", "skipped"):
                continue
            base = item.get("title", "")
            if mode == "replace":
                cap = text
            elif mode == "prefix":
                cap = f"{text} {base}".strip()
            else:
                cap = f"{base} {text}".strip()
            item["custom_caption"] = cap
            changed += 1
    manager.save_queue()
    manager.emit_state()
    _log(f"bulk title ({mode}): applied to {changed} reel(s)")
    return {"ok": True, "updated": changed, "mode": mode}


@app.post("/api/settings")
def settings(body: SettingsBody):
    with manager.lock:
        s = manager.settings
        if body.min_delay is not None:
            s["min_delay"] = max(1, body.min_delay)
        if body.max_delay is not None:
            s["max_delay"] = max(s.get("min_delay", 1), body.max_delay)
        if body.daily_cap is not None:
            s["daily_cap"] = max(0, body.daily_cap)   # 0 = unlimited
        if body.concurrent_uploads is not None:
            s["concurrent_uploads"] = max(1, min(10, body.concurrent_uploads))
        if body.dry_run is not None:
            s["dry_run"] = body.dry_run
        if body.caption_suffix is not None:
            s["caption_suffix"] = body.caption_suffix
    manager.save_settings()
    manager.emit_state()
    return {"ok": True, "settings": manager.settings}


@app.get("/api/events")
async def events():
    q = manager.subscribe()

    async def stream():
        import asyncio
        loop = asyncio.get_event_loop()
        yield f"data: {json.dumps({'type': 'state', **manager.snapshot()})}\n\n"
        try:
            while True:
                event = await loop.run_in_executor(None, q.get, True, 25)
                yield f"data: {json.dumps(event)}\n\n"
        except Exception:
            pass
        finally:
            manager.unsubscribe(q)

    return StreamingResponse(stream(), media_type="text/event-stream",
                             headers={"Cache-Control": "no-cache",
                                      "X-Accel-Buffering": "no"})


if __name__ == "__main__":
    import threading as _th
    import webbrowser

    import uvicorn

    url = "http://127.0.0.1:8586"
    _th.Timer(1.5, webbrowser.open, args=(url,)).start()
    print(f"[ReelBatch] serving on {url}")
    uvicorn.run(app, host="127.0.0.1", port=8586, log_level="warning")

