# Eliezer

Transcribes WhatsApp voice notes, and Telegram voice notes and videos (a video also gets
its subtitles back, as an `.srt` after the transcript). Two parts:

- **The status site** (`status_site/`, deployed on xhostd) is the hub.
  It receives the WhatsApp webhook, queues voice notes, answers everything that isn't a
  transcription itself, and sends every reply. It holds all platform credentials and the
  per-user limits, and serves the fleet dashboard at https://status.eliezer.ivrit.ai.
- **Edges** (`whatsapp_bot.py`) only transcribe: they lease jobs from the hub, fetch the
  audio through it, and hand back the text. Run as many as needed, anywhere.

## Running an edge

```bash
pip install -r requirements.txt   # plus ffmpeg/ffprobe on the PATH
cp .env.example .env              # fill in the queue URL and token
python whatsapp_bot.py --local    # faster-whisper on this machine's GPU
python whatsapp_bot.py            # or transcribe on RunPod (needs RUNPOD_* in .env)
```

`--num-workers N` sets concurrent transcriptions (default 1 with `--local`, else 10).
`--overflow-handler N` makes the edge take work only while more than N jobs are waiting.

### The ivrit.ai app's files on the edges

```bash
pip install -r requirements-files.txt   # stable-ts and speakers (pyannote), on top of the above
python whatsapp_bot.py --local --files
```

With `--files`, a `--local` edge also transcribes the app's files (app.ivrit.ai), but
only when it has nothing in hand and no voice message is waiting. It runs each file to
completion, as RunPod would for the app (stable-whisper, with speakers), and takes no
voice message meanwhile. The hub counts the edges taking files and always leaves
`EDGE_FILE_RESERVE` of them (default 1) to voice messages alone; past those, files go
to RunPod as before. The edge fetches each file from the app's server by a signed link,
so it needs to reach app.ivrit.ai; the first file loads the model it runs on (about
2 GB more of GPU memory beside the voice model). See `status_site/edge_files.py`.

## The status page FAQ

The "שאלות נפוצות" section at the bottom of the status page comes from
`status_site/faq.py`. Edit the `FAQ_TEXT` block there (a `q:` line, an `a:` line,
`---` between entries) and redeploy. A question with an empty `a:` is not shown until
someone writes the answer.

To work on the page locally with mock statistics (no database or credentials):

```bash
pip install fastapi uvicorn
python status_site/dev_server.py   # http://127.0.0.1:8000
```

## Deploying the status site to xhostd

The status site (`status_site/`) runs on xhostd as a standalone app. Within this repository, the site's files reside in the `status_site/` directory, while the xhostd app repository expects those files directly at its repository root (so `status_site/install.sh` and `status_site/launch.sh` serve as the root build and launch scripts).

To publish updates:

1. **Commit and push** your changes to this repository.
2. **Push the `status_site` subtree** to the xhostd git remote:
   ```bash
   git subtree push --prefix=status_site <xhostd-git-remote-url> master
   ```
   *(Alternatively, pull or clone the xhostd app repository, copy the updated files from `status_site/` into it, commit, and push to its `master` branch.)*
3. **Trigger the deployment** on xhostd:
   - Using the xhostd MCP / API: call `deploy(app_name="<app-name>", channel="prod", ref="master")`
   - Or trigger a deploy of `master` via the xhostd console.
4. **Verify the build and runtime logs** to confirm the container started and health checks pass.

## The Communicator app

Besides Telegram, the hub can deliver transcripts as push notifications through
[Communicator](https://communicator.ivrit.ai) (a Notifier instance), where Eliezer is
registered as a source. A user links it from the app, which shows a code: sending
`link <code>` to Eliezer on WhatsApp links it, and from then on their transcripts go to
the app instead of WhatsApp. The hub needs:

- `NOTIFIER_URL`: the instance, e.g. `https://communicator.ivrit.ai`.
- `NOTIFIER_SOURCE_KEY`: Eliezer's source key, from the instance's admin page.
- `NOTIFIER_PUBLIC_URL` (optional): where the status page sends people to open the app,
  if not `NOTIFIER_URL`.

Without the first two the channel is off.

## The ivrit.ai app

The ivrit.ai Android app (`ai.ivrit.app`) sends audio shared into it straight to the
hub, under the user's Google account, and fetches the result (`status_site/ivrit_app.py`):

- `POST /app/v1/jobs`: the file as the body (`Content-Type` audio/* or video/*, name in
  `X-Filename`), with `Authorization: Bearer <Google ID token>`. Answers 202 `{job_id}`.
- `GET /app/v1/jobs/{job_id}` and `GET /app/v1/jobs`: `queued`, `done` with `text`, or
  `failed` with `error` (`too_long`, `rate_limited` with `wait_minutes`,
  `duration_failed`, `unsupported`, `expired`). Kept three days.

Uploads are queued as source `app` and transcribed by the edges like any voice message,
under the same 10-minute cap and hourly limits, counted per Google account. Results go
to the app only, never to WhatsApp or Telegram. The hub needs:

- `APP_GOOGLE_CLIENT_IDS`: the app's OAuth client id(s) an ID token must be issued to.
  Without it the app's API answers 503.
- `APP_ORIGINS` (optional): where the app's pages are served from, for CORS; default
  `https://app.ivrit.ai`.
