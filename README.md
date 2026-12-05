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

The Blueprint uses the Dockerfile to install FFmpeg and Khmer fonts, checks
`/api/health`, and mounts a 1 GB persistent disk at `/app/storage`. Persistent
disks require a paid Render web service. Generated/uploaded files are cleaned
up after 24 hours.

`MAX_UPLOAD_MB` limits each video upload; it is not the storage quota. The
default per-video limit is 500 MB. The current 1 GB persistent disk may not
have enough headroom for large videos while the source and encoded output
coexist; increase disk capacity before processing large files regularly.
Keep `.env` local; only `.env.example` is safe to commit.
