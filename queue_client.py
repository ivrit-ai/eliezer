"""The edge's side of the status site's queue API.

The edge leases a job, fetches its media through the site, reports the audio's duration
for admission, and hands back the transcript. Everything user-facing - replies, limits,
statistics - happens on the site, so this is the edge's only connection to anything.
"""

import os
import socket
import time

import requests

# (connect, read) seconds. Media gets longer to read: it is a whole audio file.
REQUEST_TIMEOUT = (5, 30)
MEDIA_TIMEOUT = (10, 120)
RETRIES = 3


class StaleJob(Exception):
    """This lease no longer holds the job - it expired and another edge took it, or it
    was dropped. Nothing to do but let it go."""


class MediaTooLarge(Exception):
    """The job's media is larger than the caller will take."""


class QueueClient:
    def __init__(self, base_url, token, instance_id):
        self.base_url = base_url.rstrip("/")
        self.session = requests.Session()
        self.session.headers["Authorization"] = f"Bearer {token}"
        # Lets the site attribute leases to this edge.
        self.session.headers["X-Instance-Id"] = instance_id
        self.session.headers["X-Edge-Protocol"] = "2"
        self.started = time.time()

    def _post(self, path, payload=None, timeout=REQUEST_TIMEOUT, retries=RETRIES, data=None, headers=None):
        # A lost admit or complete costs a whole re-transcription once the lease times
        # out, so transient failures are worth a few attempts. Both are safe to repeat.
        # data/headers: a raw body instead of JSON (a rendered video).
        for attempt in range(retries):
            try:
                r = self.session.post(f"{self.base_url}{path}", json=payload, data=data, headers=headers,
                                      timeout=timeout)
                if r.status_code == 409:
                    raise StaleJob(r.text)
                r.raise_for_status()
                return r.json()
            except (requests.ConnectionError, requests.Timeout):
                if attempt == retries - 1:
                    raise
                time.sleep(0.5 * (attempt + 1))
            except requests.HTTPError as e:
                if e.response is None or e.response.status_code < 500 or attempt == retries - 1:
                    raise
                time.sleep(0.5 * (attempt + 1))

    def lease(self, max_jobs, wait_seconds, min_depth=0, pool=None, min_wait=0, files=None, lane=None):
        """(jobs, task): up to max_jobs jobs, long-polling up to wait_seconds; or, for an
        edge taking the app's files with nothing in hand (files="idle"), one file's task
        when no voice message waits. Doubles as this edge's heartbeat, so it carries the
        uptime. An edge transcribing on RunPod names its pool, so the site never hands it
        more than the endpoint has room for (the app's files share it). A render worker
        asks for lane "render" (and is never given a task)."""
        payload = {"max": max_jobs, "wait": wait_seconds, "min_depth": min_depth, "pool": pool,
                   "min_wait": min_wait, "files": files, "uptime_seconds": time.time() - self.started}
        if lane:
            payload["lane"] = lane
        body = self._post("/queue/lease", payload, timeout=(5, wait_seconds + 15), retries=1)
        return body["jobs"], body.get("task")

    def fetch_media(self, handle, path, max_bytes=None):
        """Download the job's media to path; past max_bytes, stop and raise MediaTooLarge."""
        with self.session.get(f"{self.base_url}/queue/media/{handle}", stream=True,
                              timeout=MEDIA_TIMEOUT) as r:
            if r.status_code == 404:
                raise StaleJob(r.text)
            r.raise_for_status()
            received = 0
            with open(path, "wb") as f:
                for chunk in r.iter_content(chunk_size=64 * 1024):
                    received += len(chunk)
                    if max_bytes and received > max_bytes:
                        raise MediaTooLarge(f"over {max_bytes} bytes")
                    f.write(chunk)

    def admit(self, handle, duration):
        """Whether to transcribe. On False the site has closed the job (and told the user
        why, on channels where that costs nothing)."""
        return self._post("/queue/admit", {"handle": handle, "duration": duration})["ok"]

    def release(self, handle):
        """Give back a job this edge failed on, so it is retried soon instead of when the
        lease would lapse."""
        self._post("/queue/release", {"handle": handle}, retries=1)

    def complete(self, handle, text=None, error=None, transcription_seconds=None, duration=None,
                 segments=None):
        """Hand back the transcript (or the reason there is none); the site replies.
        segments are its timings ([{start, end, text}]), for subtitles; sites that
        predate them ignore the field."""
        payload = {
            "handle": handle, "text": text, "error": error,
            "transcription_seconds": transcription_seconds, "duration": duration,
        }
        if segments:
            payload["segments"] = segments
        self._post("/queue/complete", payload)


    def task_progress(self, handle, percent, stage):
        """Keep a file task's lease while it runs (and this edge's heartbeat)."""
        self._post("/queue/task/progress", {
            "handle": handle, "percent": percent, "stage": stage,
            "uptime_seconds": time.time() - self.started,
        })

    def task_done(self, handle, segments=None, error=None):
        """Hand back a file task's segments (or why there are none)."""
        self._post("/queue/task/done", {"handle": handle, "segments": segments, "error": error},
                   timeout=MEDIA_TIMEOUT)

    def rendered(self, handle, path, width, height, duration):
        """Hand back a render job's video (an mp4); the site sends it to the user."""
        with open(path, "rb") as f:
            data = f.read()
        self._post(f"/queue/rendered/{handle}", data=data, timeout=MEDIA_TIMEOUT,
                   headers={"Content-Type": "video/mp4", "X-Width": str(width),
                            "X-Height": str(height), "X-Duration": str(duration)})

    def render_failed(self, handle, error):
        """Give up on a render job for good (it will never fit or decode)."""
        self._post("/queue/render-failed", {"handle": handle, "error": error})


def make_queue_client():
    url = os.getenv("QUEUE_API_URL")
    if not url:
        raise RuntimeError("QUEUE_API_URL is not set: the edge needs the status site's queue")
    return QueueClient(
        url,
        os.getenv("QUEUE_TOKEN", ""),
        os.getenv("INSTANCE_ID") or socket.gethostname(),
    )
