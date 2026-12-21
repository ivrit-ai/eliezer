# End-to-end tests

Each suite starts a throwaway Postgres in Docker and the real hub (`status_site/`)
under uvicorn. The WhatsApp and Telegram suites also run a real edge (`whatsapp_bot.py`)
with only the model call stubbed, against fake WhatsApp Graph and Telegram Bot APIs,
using real audio generated with ffmpeg.

| Suite | Covers |
|---|---|
| `test_srt.py` | Subtitles (`status_site/srt.py`), no Docker: validation of the segments edges send, SRT output (one cue per segment) with right-to-left marks. |
| `test_file_compare.py` | The app's short recordings compared on the edge (`file_compare.py`), no Docker: words and edits counted as the site and the phones count them, the report's numbers (no words), where it goes, and the zipformer itself when sherpa-onnx is installed. |
| `test_queue.py` | Queue mechanics: signed webhooks, dedup, batch splitting, expiry and the sweeper, poison messages, the overflow threshold, edge auth, long-polls, prompt SIGTERM, optional segments on completion. |
| `test_whatsapp.py` | The WhatsApp path end to end: media through the hub, admission (10-minute cap, fleet-wide rate limits), transcripts-only WhatsApp replies, the pricing notice, long replies, send retries and resumption, safe completion retries, statistics. |
| `test_telegram.py` | Telegram, linking and admin: link flow, delivery to Telegram, the reply policy and allowlist, unlink and blocked bots, groups and `/transcribe`, group and sent-message counters, recovery from media failures, videos answered with their transcript and an `.srt`, admins told when an edge stops reporting and when it is back. |
| `test_notifier.py` | The Notifier app as an output: linking by code from WhatsApp and from a Telegram deep link, transcripts to the app instead of WhatsApp, a number moving to Telegram keeping its app, `/unlink` with an app linked, retries on 429, unbinding on 410, dashboard counters. |
| `test_app.py` | The ivrit.ai app as a source: Google ID tokens (issuer, audience, expiry, signature, verified email), upload limits (type, 20 MB, three waiting per account), the real edge transcribing app uploads (direct and converted), refusals reported to the app (too long, unsupported, hourly limit per account), results only to the app (never the outbox), and CORS for the app's origin. |
| `test_edge_files.py` | The app's files on the edges: the edges pool (edges taking files, less the reserve), edges before RunPod, tasks handed over only under an edges credit, voice messages before tasks, one task per idle edge, progress and segments back to the app's server, retried results, lapsed task leases taken by another edge, a lapsed credit going back to the edges, unclaimed tasks, background files (the edges' idle time only, one slot left free, never RunPod), app servers granted only their own app's jobs, a server's own token binding it to its app and keeping it from users' jobs and quotas, and the real edge (model stubbed) running a file to completion while taking no voice message, and one marked to compare: fetched once, Turbo reading that copy, the zipformer's numbers to the app's server only after the segments. |
| `test_credits.py` | Credits for the ivrit.ai app's files: the app server's token, the weekly quota (charged at registration, refunded once on cancel, expiry or failure; an owner's own cap, set by the app's admins), lanes and the shared RunPod pool's capacity, round-robin between owners with one running each, long files limited to their share, an overflow edge leasing for the pool alongside, a retried admit charged once, heartbeats and progress, a lapsed credit granted again with its backend ref, cancel through the heartbeat, byok pools sized by the job, the sweeper sparing held jobs, buckets surviving a restart, and long-polls woken by new work. |

## Running

Needs Docker, `ffmpeg`/`ffprobe`, and the hub's and edge's dependencies:

```bash
pip install -r status_site/requirements.txt -r requirements.txt
tests/run_all.sh          # or: python tests/test_telegram.py
```

Each prints one PASS/FAIL line per check and exits non-zero on any failure. Logs go to
a temporary directory (`eliezer-test-*`), which is left behind for inspection.
