# ReelBatch — Instagram Reels Batch Uploader (No Official API)

Local web app that batch-uploads reels to **your** Instagram account using
[instagrapi](https://github.com/subzeroid/instagrapi) (unofficial private API —
no Meta developer account, no tokens, no app review).

## Quick Start
1. Double-click **`start.bat`** (or run `python app.py`)
2. Browser opens at **http://127.0.0.1:8586**
3. Log in once (username + password, 2FA code if enabled) — the session is
   cached to `cache\ig_session.json`, so you never log in again
4. **Drag & drop** your reel files (or click *Scan my workspace folders* to
   auto-import all 669 videos already here)
5. Reel title = video filename (extension removed) — editable via
   *Caption suffix* for hashtags applied to every reel, or use the
   **Bulk title** box to replace / prefix / append one title on every
   un-posted reel at once
6. Toggle **DRY RUN** first to test the whole pipeline without posting,
   then press **▶ Start uploading**

## Safety Features
- **Parallel uploads** — up to 10 lanes (default 3) upload simultaneously; each
  lane gets its own instagrapi client built from the same cached session, so
  device fingerprints stay identical
- Randomized delay between posts per lane (default 90–180 s) + per-request delays
- Daily upload cap (default 50) — all lanes stop automatically when reached
- Session reuse (never re-logins on every run — avoids Instagram flags)
- Auto-stop on risk errors (`feedback_required`, `challenge_required`, etc.)
- **Caption auto-repair** — Instagram's private API often drops the caption
  of freshly published reels; ReelBatch detects it and instantly re-applies
  the title/hashtags via the same edit endpoint the IG app uses.
  If Instagram **content-flags** a reel (seen with DMCA-prone content), it
  strips the caption AND locks the media from edits (`feedback_required`) —
  ReelBatch detects that once, marks the reel 🚫 in the queue and stops
  retrying (retries are futile and risk action-blocks)
- One automatic retry (120 s cooldown) for transient failures
- **Review gate** — any reel that lands back in pending a **2nd time**
  (transient retry, manual "Retry failed", or crash recovery) is flagged
  `⚠ REVIEW`: the worker skips it until you press **✓ approve** (re-queue)
  or **✗ skip** (never upload) in the dashboard
- Pause / Resume / Stop at any time; queue survives app restarts

## Files & Folders
| Path | Purpose |
|---|---|
| `app.py` | FastAPI server + upload worker |
| `static/index.html` | Drag & drop UI |
| `cache/ig_session.json` | Cached Instagram login session |
| `cache/queue.json` | Persistent upload queue with statuses |
| `cache/settings.json` | Delays, cap, dry-run, caption suffix |
| `cache/logs/` | Daily activity logs |
| `uploads/` | Files staged from drag & drop |

## ⚠️ Disclaimer
This uses Instagram's **unofficial** private API, which violates their Terms
of Service. Risks include temporary action blocks or account restriction.
Use conservative pacing (high delays, low daily caps) and preferably a
business/creator account you can afford to risk.
