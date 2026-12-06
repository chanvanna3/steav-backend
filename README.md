# $teav Dubbing Backend

FastAPI service for video translation and Khmer voiceover generation.

## Deploy to Render

This repository contains the backend at its root. Create a Render Blueprint
from `render.yaml`; do not set a separate root directory.

Provide `GROQ_API_KEY`, `GEMINI_API_KEY`, `GOOGLE_CLIENT_ID`, and
`CORS_ORIGINS` when Render prompts for them. Set `CORS_ORIGINS` to the exact
Vercel frontend origin, including `https://` and without a trailing slash.
If using a custom frontend domain as well, add both origins separated by a
comma.
Set the backend `GOOGLE_CLIENT_ID` to the exact same OAuth client ID as
`NEXT_PUBLIC_GOOGLE_CLIENT_ID` in the Vercel frontend project, then redeploy
both services after changing either value.

## Shared site login

To show the welcome/login screen, set `APP_ACCESS_USER_ID` and
`APP_ACCESS_PASSCODE` in the Render service environment, then redeploy the
backend. These values are checked by the backend; they are not embedded in
frontend code. The Render Blueprint defaults the user ID to `steav`; choose a
new, unique passcode directly in Render. Any passcode previously shared in
chat should be considered exposed and must not be reused. Do not send the new
passcode in chat or commit it to GitHub. Both values must be set; if either is
missing, the login gate cannot authenticate users.

The browser remembers a successful login on that device for up to one year.
Changing the configured passcode invalidates existing access sessions. This
shared gate is separate from Google sign-in and license activation; those
flows remain in place after the welcome screen.

Google account sessions are remembered in that browser for up to one year.
Only one device session is active per Google account; signing in on another
device replaces the previous session without changing the account's license.

Google sign-in and the license are tied to the Google Account ID, not to the
display name or email address. Signing out removes the current device session;
suspending an account invalidates its session.

## Video encoding

The optional Fast Mode uses FFmpeg's `ultrafast` H.264 preset instead of the
default `veryfast` preset. It can shorten the final encoding step, with larger
output files as a tradeoff. During encoding, job progress is updated from
FFmpeg's reported output time.

Burned Khmer subtitles are UTF-8 SRT rendered by FFmpeg's `subtitles` filter
through libass, not `drawtext`. The Docker image installs libass, HarfBuzz, and
Noto Sans Khmer; its build checks that the subtitles filter and Khmer font are
available so Khmer vowel and subscript shaping is preserved.

## License administration

The Google Sheets Apps Script can activate a plan directly for an existing
account through `/api/admin/license/activate`. Configure the backend URL and
the Render `ADMIN_SECRET` in the Apps Script project properties, then select
the customer's row and choose **Activate selected plan** from the license
menu. The row must contain the customer's exact Google Account ID and plan.
Keep one row per purchase; retrying the same row is safe and will not grant
the plan twice. A new purchase stacks its duration onto any unexpired plan.

The existing license-key activation flow remains available. Do not put
`ADMIN_SECRET` or `LICENSE_SIGNING_SECRET` in the frontend or commit them.

## Dubbing job cancellation

The authenticated frontend can restore the account's active job with
`GET /api/jobs/active` and cancel it with `POST /api/jobs/{job_id}/cancel`.
Cancellation stops the running pipeline subprocesses and removes temporary
inputs and partial output. If a server restart interrupted a job, the active
job lookup marks it failed so the account can start another job.

The Blueprint uses the Dockerfile to install FFmpeg and Khmer fonts, checks
`/api/health`, and mounts a 2 GB persistent disk at `/app/storage`. Persistent
disks require a paid Render web service. Generated/uploaded files are cleaned
up after 24 hours.

License accounts and redeemed-key records are stored in SQLite at
`$STORAGE_DIR/jobs.db`. The `/api/health` response reports
`persistent_storage_mounted` and `license_database_exists`; both should be
`true` on the deployed service. If the persistent storage flag is false, align
the Render disk mount with `STORAGE_DIR` before activating more keys. A disk
that is newly attached or mounted at a different path will not contain the
previous database automatically.

`MAX_UPLOAD_MB` limits each video upload; it is not the storage quota. The
default per-video limit is 500 MB. The current 2 GB persistent disk may not
have enough headroom for large videos while the source and encoded output
coexist; increase disk capacity before processing large files regularly.
Keep `.env` local; only `.env.example` is safe to commit.
