"""Edge files: the ivrit.ai app's files on the edges' own GPUs - the edges pool sized by
the edges taking files less the reserve, edges before RunPod, tasks handed over under
an edges credit only, voice messages before tasks, one task per idle edge, progress
and segments back to the app's server, retried results, lapsed task leases taken by
another edge, a lapsed credit going back to the edges, unclaimed tasks, background files
(galatz's radio hours: the edges' idle time only, one slot left free, never RunPod),
app servers granted only their own app's jobs, a server's own token binding it to its
app and keeping it from users' jobs and quotas, and the real edge running a file to
completion (model stubbed) while taking no voice message.
Against a throwaway Postgres; see tests/README.md."""

import json
import os
import socket
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import psycopg

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(HERE)
sys.path.insert(0, HERE)
import support  # noqa: E402

SP = support.workdir()
TOKEN = "app-server-token"
QUEUE_TOKEN = "queue-token"
results = []
HUB = None


def check(name, cond, detail=""):
    results.append((name, bool(cond)))
    print(("PASS " if cond else "FAIL ") + name + (f"  [{detail}]" if detail and not cond else ""))


def free_port():
    s = socket.socket()
    s.bind(("", 0))
    port = s.getsockname()[1]
    s.close()
    return port


def http(method, path, body=None, token=TOKEN, edge=None, timeout=30):
    data = json.dumps(body).encode() if body is not None else None
    h = {"Content-Type": "application/json"} if data is not None else {}
    if token:
        h["Authorization"] = "Bearer " + token
    if edge:
        h["X-Instance-Id"] = edge
    r = urllib.request.Request(HUB + path, data=data, method=method, headers=h)
    try:
        with urllib.request.urlopen(r, timeout=timeout) as resp:
            return resp.status, json.loads(resp.read() or b"null")
    except urllib.error.HTTPError as e:
        raw = e.read()
        try:
            return e.code, json.loads(raw)
        except ValueError:
            return e.code, raw


def register(job_id, owner, duration=60):
    return http("POST", "/credits/jobs", {"job_id": job_id, "owner": owner, "duration": duration, "charge": False})


def wait(n=10, secs=0):
    st, body = http("POST", "/credits/wait", {"max": n, "wait": secs, "byok": False})
    assert st == 200, (st, body)
    return {g["job_id"]: g for g in body["grants"]}


def lease(edge, files="idle", n=1):
    st, body = http("POST", "/queue/lease", {"max": n, "wait": 0, "files": files}, token=QUEUE_TOKEN, edge=edge)
    assert st == 200, (st, body)
    return body["jobs"], body.get("task")


def wa_body(mid):
    value = {"messaging_product": "whatsapp",
             "metadata": {"display_phone_number": "15550000000", "phone_number_id": "PNID"},
             "contacts": [{"profile": {"name": "T"}, "wa_id": "972500000001"}],
             "messages": [{"from": "972500000001", "id": mid, "timestamp": str(int(time.time())),
                           "type": "audio", "audio": {"id": "media-" + mid, "mime_type": "audio/ogg"}}]}
    return json.dumps({"object": "whatsapp_business_account",
                       "entry": [{"id": "WABA", "changes": [{"field": "messages", "value": value}]}]})


SPEC = {"url": "http://example.invalid/download/x", "model": "ivrit-ai/whisper-large-v3-turbo-ct2",
        "engine": "stable-whisper", "diarize": True}
SEGMENTS = [{"text": "שלום", "start": 0.0, "end": 1.0, "speakers": ["SPEAKER_00"], "words": [], "extra_data": {}}]


# The app's server, as far as the edge sees it: the file behind a signed link, and
# where an edge reports a comparison with the zipformer.
DOWNLOADS = []
COMPARISONS = []


class FakeAppServer(BaseHTTPRequestHandler):
    def do_GET(self):
        DOWNLOADS.append(self.path)
        self.send_response(200)
        self.send_header("Content-Type", "audio/ogg")
        self.end_headers()
        self.wfile.write(b"OggS" + b"\0" * 1000)

    def do_POST(self):
        COMPARISONS.append((self.path, json.loads(self.rfile.read(int(self.headers["Content-Length"])))))
        self.send_response(204)
        self.end_headers()

    def log_message(self, *args):
        pass


def main():
    global HUB
    pg_port, hub_port, app_port = free_port(), free_port(), free_port()
    HUB = f"http://127.0.0.1:{hub_port}"
    subprocess.run(["docker", "rm", "-f", "eliezer-edgefiles-pg"], capture_output=True)
    subprocess.run(["docker", "run", "-d", "--name", "eliezer-edgefiles-pg", "-e", "POSTGRES_PASSWORD=pw",
                    "-p", f"127.0.0.1:{pg_port}:5432", "postgres:16-alpine"], check=True, capture_output=True)
    for _ in range(60):
        if subprocess.run(["docker", "exec", "eliezer-edgefiles-pg", "pg_isready", "-U", "postgres"],
                          capture_output=True).returncode == 0:
            break
        time.sleep(0.5)
    time.sleep(1)
    dburl = f"postgresql://postgres:pw@127.0.0.1:{pg_port}/postgres"
    env = dict(os.environ, DATABASE_URL=dburl, QUEUE_TOKEN=QUEUE_TOKEN, APP_SERVER_TOKEN=TOKEN,
               APP_TOKENS="galatz=galatz-token",
               CREDIT_POOLS="runpod=1", CREDIT_LEASE_SECONDS="4", EDGE_TASK_LEASE_SECONDS="3",
               EDGE_FILE_RESERVE="1", EDGE_TASK_UNCLAIMED_SECONDS="6", QUEUE_SWEEP_INTERVAL_SECONDS="1",
               PORT=str(hub_port), WHATSAPP_GRAPH_URL="http://127.0.0.1:9", TELEGRAM_API_URL="http://127.0.0.1:9")
    hubdir = os.path.join(REPO, "status_site")
    subprocess.run([sys.executable, "-c", "import app; app.init_db(); app.init_queue_db()"],
                   cwd=hubdir, env=env, check=True)
    hub = subprocess.Popen([sys.executable, "-m", "uvicorn", "app:app", "--host", "127.0.0.1",
                            "--port", str(hub_port), "--workers", "1", "--no-access-log"],
                           cwd=hubdir, env=env, stdout=open(os.path.join(SP, "hub.log"), "a"),
                           stderr=subprocess.STDOUT)
    app_server = ThreadingHTTPServer(("127.0.0.1", app_port), FakeAppServer)
    threading.Thread(target=app_server.serve_forever, daemon=True).start()
    conn = psycopg.connect(dburl, autocommit=True)
    q = lambda sql, *a: conn.execute(sql, a).fetchall()
    try:
        for _ in range(50):
            try:
                urllib.request.urlopen(HUB + "/favicon.ico", timeout=2)
                break
            except OSError:
                time.sleep(0.2)

        # --- no edge takes files: RunPod only
        register("solo", "g:solo")
        got = wait()
        check("no edge taking files -> the file goes to RunPod", got.get("solo", {}).get("pool") == "runpod", got)
        http("POST", "/credits/done", {"handle": got["solo"]["handle"], "status": "done"})

        # --- two edges taking files, one of them reserved for voice messages: room for one
        for edge in ("gpu-1", "gpu-2"):
            jobs, task = lease(edge)
            check(f"{edge}: an idle edge with nothing waiting gets nothing", jobs == [] and task is None, (jobs, task))
        st, status = http("GET", "/credits/status")
        check("the edges pool is the edges taking files less the reserve",
              status["pools"]["edges"] == {"capacity": 1, "in_use": 0}, status)
        for i in range(3):
            register(f"f-{i}", f"g:{i}")
        got = wait()
        pools = {j: g["pool"] for j, g in got.items()}
        check("edges first, then RunPod, then nothing", pools == {"f-0": "edges", "f-1": "runpod"}, pools)
        edge_credit, runpod_credit = got["f-0"]["handle"], got["f-1"]["handle"]

        # --- tasks only under an edges credit
        st, _ = http("POST", "/credits/task", {"handle": runpod_credit, "spec": SPEC})
        check("a RunPod credit cannot hand a task to the edges -> 409", st == 409, st)
        st, _ = http("POST", "/credits/task", {"handle": "nope", "spec": SPEC})
        check("an unknown credit -> 409", st == 409, st)
        st, _ = http("POST", "/credits/task", {"handle": edge_credit, "spec": SPEC}, token=QUEUE_TOKEN)
        check("the edges' token cannot hand over tasks -> 401", st == 401, st)
        st, _ = http("POST", "/credits/task", {"handle": edge_credit, "spec": SPEC})
        check("an edges credit hands over its task", st == 200, st)
        st, t = http("GET", "/credits/task/f-0")
        check("...which waits for an edge", st == 200 and t["status"] == "queued", (st, t))

        # --- voice messages first
        conn.execute("INSERT INTO queue_messages (source, body, sent_at, expires_at) "
                     "VALUES ('whatsapp', %s, now(), now() + interval '3 hours');", (wa_body("v-1"),))
        jobs, task = lease("gpu-1")
        check("an idle edge gets the waiting voice message, not the task", len(jobs) == 1 and task is None,
              (jobs, task))
        jobs, task = lease("gpu-2", files="busy")
        check("a busy edge is never handed a task", jobs == [] and task is None, (jobs, task))
        jobs, task = lease("gpu-2")
        check("an idle edge with no voice message waiting gets the task",
              jobs == [] and task and task["job_id"] == "f-0" and task["spec"] == SPEC, (jobs, task))
        jobs, task2 = lease("gpu-1")
        check("one task, one edge", task2 is None, task2)
        st, t = http("GET", "/credits/task/f-0")
        check("the app's server sees it running", t["status"] == "running" and t["attempts"] == 1, t)

        # --- progress, segments, retries
        st, _ = http("POST", "/queue/task/progress", {"handle": task["handle"], "percent": 40, "stage": "Transcribing"},
                     token=QUEUE_TOKEN, edge="gpu-2")
        st2, t = http("GET", "/credits/task/f-0")
        check("progress reaches the app's server", st == 200 and t["progress"] == {"percent": 40, "stage": "Transcribing"},
              (st, t))
        st, _ = http("POST", "/queue/task/done", {"handle": "stale", "segments": SEGMENTS}, token=QUEUE_TOKEN)
        check("done with a handle that holds nothing -> 409", st == 409, st)
        st, _ = http("POST", "/queue/task/done", {"handle": task["handle"], "segments": SEGMENTS},
                     token=QUEUE_TOKEN, edge="gpu-2")
        st2, _ = http("POST", "/queue/task/done", {"handle": task["handle"], "segments": SEGMENTS},
                      token=QUEUE_TOKEN, edge="gpu-2")
        check("done is accepted, and again when retried", st == 200 and st2 == 200, (st, st2))
        st, t = http("GET", "/credits/task/f-0")
        check("the segments reach the app's server", t["status"] == "done" and t["segments"] == SEGMENTS, t)
        http("POST", "/credits/done", {"handle": edge_credit, "status": "done"})
        http("POST", "/credits/done", {"handle": runpod_credit, "status": "done"})
        st, _ = http("GET", "/credits/task/f-0")
        check("the credit returned, its task is gone", st == 404, st)

        # --- an edge that stops reporting: its lease lapses, another edge takes the task
        got = wait()
        check("the next file goes to the freed edges slot", got.get("f-2", {}).get("pool") == "edges", got)
        lapsing_credit = got["f-2"]["handle"]
        http("POST", "/credits/task", {"handle": lapsing_credit, "spec": SPEC})
        _, first = lease("gpu-1")
        time.sleep(3.5)
        _, second = lease("gpu-2")
        check("a lapsed task lease goes to another edge", second and second["job_id"] == "f-2", second)
        st, _ = http("POST", "/queue/task/progress", {"handle": first["handle"]}, token=QUEUE_TOKEN, edge="gpu-1")
        check("the first edge's lease is lost -> 409", st == 409, st)
        st, t = http("GET", "/credits/task/f-2")
        check("...and the task counts its second attempt", t["attempts"] == 2, t)

        # --- a lapsed credit goes back to the edges, room or not
        register("f-3", "g:3")
        time.sleep(4.5)  # f-2's credit is never heartbeated: it lapses
        got = wait()
        check("a lapsed edges credit is granted again, still the edges', with its backend ref",
              got.get("f-2", {}).get("pool") == "edges" and got["f-2"]["backend_ref"] == {"edge": True}, got)
        check("...beside a new file taking the edges' one free slot", got.get("f-3", {}).get("pool") == "edges", got)
        st, t = http("GET", "/credits/task/f-2")
        check("...and its task is still there to attach to", t["status"] == "running", t)
        for g in got.values():
            http("POST", "/credits/done", {"handle": g["handle"], "status": "failed"})

        # --- a task no edge takes fails
        register("f-4", "g:4")
        got = wait()
        http("POST", "/credits/task", {"handle": got["f-4"]["handle"], "spec": SPEC})
        deadline = time.time() + 15
        t = {}
        while time.time() < deadline:
            _, t = http("GET", "/credits/task/f-4")
            if t["status"] == "failed":
                break
            time.sleep(0.5)
        check("a task no edge takes fails as unclaimed", t.get("error") == "unclaimed", t)
        http("POST", "/credits/done", {"handle": got["f-4"]["handle"], "status": "failed"})

        # --- one RunPod already has (its credit lapsed mid-run) stays with RunPod
        register("f-5", "g:5")
        conn.execute("UPDATE queue_messages SET backend_ref = %s WHERE job_id = 'f-5'",
                     (json.dumps({"job": "rp-1", "endpoint": "ep"}),))
        lease("gpu-1")
        got = wait()
        check("a file RunPod already runs goes back to RunPod, though the edges have room",
              got.get("f-5", {}).get("pool") == "runpod", got)
        http("POST", "/credits/done", {"handle": got["f-5"]["handle"], "status": "done"})
        conn.execute("DELETE FROM queue_messages")

        # --- background files (galatz's radio hours): the edges' idle time only
        done = lambda g: http("POST", "/credits/done", {"handle": g["handle"], "status": "done"})  # noqa: E731
        for edge in ("gpu-1", "gpu-2"):
            lease(edge)  # both still taking files: room for one
        st, view = http("POST", "/credits/jobs", {"job_id": "bg-1", "owner": "s:u", "duration": 60, "background": True})
        row = q("SELECT lane, charged FROM credit_jobs WHERE job_id = 'bg-1'")
        check("a background file waits in a lane of its own, charged nothing, with no estimate",
              st == 201 and row == [("file_background", False)] and "eta_seconds" not in view, (st, view, row))
        age = q("SELECT extract(epoch FROM expires_at - sent_at)::int FROM queue_messages WHERE job_id = 'bg-1'")
        check("...and may wait a week, not a day", age and age[0][0] >= 6 * 24 * 3600, age)
        register("own-1", "g:own-1")
        register("own-2", "g:own-2")
        got = wait()
        check("files of people's own take the edges and RunPod first",
              {j: g["pool"] for j, g in got.items()} == {"own-1": "edges", "own-2": "runpod"}, got)
        done(got["own-2"])
        check("with the edges busy and RunPod free, a background file is never sent to RunPod", wait() == {})
        done(got["own-1"])
        register("own-3", "g:own-3")
        got = wait()
        check("a free edges slot goes to someone's own file before a background one",
              set(got) == {"own-3"} and got["own-3"]["pool"] == "edges", got)
        done(got["own-3"])
        check("with a single edge slot, a background file leaves it free for a file arriving", wait() == {})
        lease("gpu-3")  # three taking files: room for two
        http("POST", "/credits/jobs", {"job_id": "bg-2", "owner": "s:u", "duration": 60, "background": True,
                                       "max_running": 2})
        got = wait()
        check("with two, background files take one and leave the other free",
              len(got) == 1 and set(got) <= {"bg-1", "bg-2"} and all(g["pool"] == "edges" for g in got.values()), got)
        for g in got.values():
            done(g)
        got = wait()
        check("...and the next one gets it once the first is done", len(got) == 1, got)
        for g in got.values():
            done(g)

        # --- app servers: each granted only its own app's jobs (staging beside production)
        st, _ = http("POST", "/credits/jobs", {"job_id": "stg-1", "owner": "g:s", "duration": 60, "charge": False,
                                               "app": "staging"})
        check("a job registered for an app (staging)", st == 201, st)
        check("...is never granted to the server of no app (production)", "stg-1" not in wait())
        st, body = http("POST", "/credits/wait", {"max": 5, "wait": 0, "byok": False, "app": "staging"})
        grants = {g["job_id"]: g for g in body["grants"]}
        check("...but to staging's server", set(grants) == {"stg-1"}, body)
        done(grants["stg-1"])
        register("prod-1", "g:p")
        st, body = http("POST", "/credits/wait", {"max": 5, "wait": 0, "byok": False, "app": "staging"})
        check("staging's server is never granted production's jobs", body["grants"] == [], body)
        got = wait()
        done(got["prod-1"])
        st, _ = http("POST", "/credits/jobs", {"job_id": "bad-app", "owner": "g:b", "duration": 60, "app": "Staging!"})
        check("an app name of another form -> 400", st == 400, st)
        conn.execute("DELETE FROM queue_messages")

        # --- a server with a token of its own (galatz): always its token's app
        gwait = lambda body: http("POST", "/credits/wait", {"max": 5, "wait": 0, "byok": False, **body},  # noqa: E731
                                  token="galatz-token")[1]["grants"]
        st, _ = http("POST", "/credits/jobs", {"job_id": "gz-1", "owner": "s:galatz", "duration": 3600,
                                               "background": True}, token="galatz-token")
        app_of = q("SELECT spec->>'app' FROM credit_jobs WHERE job_id = 'gz-1'")
        check("a job registered with galatz's token is galatz's", st == 201 and app_of == [("galatz",)], (st, app_of))
        st, _ = http("POST", "/credits/jobs", {"job_id": "gz-2", "owner": "s:galatz", "duration": 60, "app": ""},
                     token="galatz-token")
        app_of = q("SELECT spec->>'app' FROM credit_jobs WHERE job_id = 'gz-2'")
        check("...even one naming no app (production's)", st == 201 and app_of == [("galatz",)], (st, app_of))
        lane = q("SELECT lane FROM credit_jobs WHERE job_id = 'gz-2'")
        check("...and in the background lane though it asked for none: never RunPod", lane == [("file_background",)],
              lane)
        for path, body in (("/credits/cancel", {"job_id": "gz-2", "owner": "s:galatz"}),
                           ("/credits/quota", {"owner": "g:p", "cap_seconds": 3600})):
            st, _ = http("POST", path, body, token="galatz-token")
            check(f"galatz's token may not POST {path} -> 403", st == 403, st)
        st, _ = http("GET", "/credits/quota?owner=g:p", token="galatz-token")
        check("...nor read a user's quota -> 403", st == 403, st)
        http("POST", "/credits/cancel", {"job_id": "gz-2", "owner": "s:galatz"})
        register("prod-2", "g:p")
        st, body = http("GET", "/credits/jobs?owner=g:p", token="galatz-token")
        st2, body2 = http("GET", "/credits/jobs?ids=prod-2,gz-1", token="galatz-token")
        st, _ = http("POST", "/credits/jobs", {"job_id": "prod-2", "owner": "g:p", "duration": 60}, token="galatz-token")
        check("...cannot read one by registering its job_id again -> 409", st == 409, st)
        check("galatz's token lists only galatz's jobs",
              body["jobs"] == [] and [j["job_id"] for j in body2["jobs"]] == ["gz-1"], (body, body2))
        check("galatz's server is never granted production's jobs, naming no app",
              "prod-2" not in {g["job_id"] for g in gwait({"app": ""})})
        check("...and its background hour waits while a file of production's waits", gwait({}) == [])
        got = wait()
        check("production's server is never granted galatz's", set(got) == {"prod-2"}, got)
        http("POST", "/credits/task", {"handle": got["prod-2"]["handle"],
                                       "spec": {"url": "http://x/a.opus", "model": "m"}})
        st, _ = http("GET", "/credits/task/prod-2", token="galatz-token")
        st2, _ = http("GET", "/credits/task/prod-2")
        check("galatz's token cannot read a user's task (its transcript) -> 404", (st, st2) == (404, 200), (st, st2))
        done(got["prod-2"])
        grants = {g["job_id"]: g for g in gwait({})}
        check("with no one's file waiting, galatz's hour gets an idle edge",
              set(grants) == {"gz-1"} and grants["gz-1"]["pool"] == "edges", grants)
        done(grants["gz-1"])
        st, _ = http("POST", "/credits/wait", {"max": 1, "wait": 0}, token="another-token")
        check("a token of no server -> 401", st == 401, st)
        conn.execute("DELETE FROM queue_messages")

        # ===== the real edge (model stubbed)
        os.environ.update(QUEUE_API_URL=HUB, QUEUE_TOKEN=QUEUE_TOKEN, INSTANCE_ID="edge-t",
                          RUNPOD_API_KEY="dummy", RUNPOD_ENDPOINT_ID="dummy")
        os.environ.pop("PORT", None)
        os.chdir(SP)
        sys.path.insert(0, REPO)
        import whatsapp_bot
        from ivrit.types import Segment

        running = threading.Event()
        sources = []

        class FakeFileModel:
            def __init__(self, model):
                self.model = model

            def transcribe(self, language, diarize, on_progress, url=None, path=None):
                sources.append(path or url)
                if url:
                    urllib.request.urlopen(url).read()
                running.set()
                for i in range(1, 5):
                    on_progress({"step_fraction": i / 4, "description": "Transcribing audio"})
                    time.sleep(1)
                return {"segments": [Segment(**s) for s in SEGMENTS]}

        whatsapp_bot.ivrit.load_model = lambda engine, model, **kw: FakeFileModel(model)
        edge = whatsapp_bot.WhatsAppBot(num_workers=1, local=True, files=True)
        threading.Thread(target=edge.run, daemon=True).start()

        lease("gpu-1")  # three edges take files now: room for two
        register("real-1", "g:r")
        got = wait(secs=5)
        check("with the real edge polling, the file goes to the edges", got.get("real-1", {}).get("pool") == "edges", got)
        spec = dict(SPEC, url=f"http://127.0.0.1:{app_port}/download/real-1?t=signed")
        http("POST", "/credits/task", {"handle": got["real-1"]["handle"], "spec": spec})
        check("the real edge takes the task and fetches the file itself",
              running.wait(15) and DOWNLOADS[-1:] == ["/download/real-1?t=signed"], DOWNLOADS)
        conn.execute("INSERT INTO queue_messages (source, body, sent_at, expires_at) "
                     "VALUES ('whatsapp', %s, now(), now() + interval '3 hours');", (wa_body("v-2"),))
        time.sleep(2)
        leased_by = q("SELECT leased_by FROM queue_messages WHERE lane = 'interactive'")
        check("while it runs a file, the edge takes no voice message", leased_by == [(None,)], leased_by)
        jobs, _ = lease("gpu-1")
        check("...which another edge takes", len(jobs) == 1, jobs)
        t = {}
        deadline = time.time() + 20
        while time.time() < deadline:
            _, t = http("GET", "/credits/task/real-1")
            if t["status"] in ("done", "failed"):
                break
            time.sleep(0.5)
        check("the file runs to completion and its segments reach the app's server",
              t.get("status") == "done" and t.get("segments") == SEGMENTS, t)
        with edge.activity_lock:
            watched = dict(edge.worker_activity)
        check("...and the finished file task leaves nothing for the monitor to call stuck",
              "File" not in watched, watched)
        check("...nor compares it: the server did not ask", COMPARISONS == [], COMPARISONS)

        # ===== a short one the server wants compared with the zipformer (file_compare.py; its
        # model stubbed too: two seconds of sound, heard as Turbo's word and one more)
        whatsapp_bot.file_compare.samples = lambda path: [0.0] * 32000
        whatsapp_bot.file_compare.zipformer_text = lambda sound: "שלום עולם"
        whatsapp_bot.file_compare.recognizer = lambda: None
        running.clear()
        register("real-2", "g:r2")
        got = wait(secs=5)
        check("the next file goes to the edges too", got.get("real-2", {}).get("pool") == "edges", got)
        spec = dict(SPEC, url=f"http://127.0.0.1:{app_port}/download/real-2?t=signed", compare=True)
        http("POST", "/credits/task", {"handle": got["real-2"]["handle"], "spec": spec})
        deadline = time.time() + 30
        while time.time() < deadline and not COMPARISONS:
            time.sleep(0.5)
        _, t = http("GET", "/credits/task/real-2")
        check("compared: the edge fetches the file once, and Turbo reads that copy",
              DOWNLOADS.count("/download/real-2?t=signed") == 1 and sources[-1] and not sources[-1].startswith("http"),
              (DOWNLOADS, sources))
        body = COMPARISONS[0][1] if COMPARISONS else {}
        check("...the segments reach the app's server, then the numbers do, at its /compare",
              t.get("status") == "done" and COMPARISONS and COMPARISONS[0][0] == "/compare"
              and body.get("platform") == "edge" and body.get("device") == "edge-t" and body.get("audioSeconds") == 2.0
              and (body.get("words"), body.get("otherWords"), body.get("edits")) == (1, 2, 1), (t.get("status"), COMPARISONS))
        check("...with no words in it", "שלום" not in json.dumps(body, ensure_ascii=False), body)
        time.sleep(1)
        with edge.activity_lock:
            watched = dict(edge.worker_activity)
        check("...its copy deleted, and nothing left for the monitor",
              not os.path.exists(sources[-1]) and "File" not in watched, (sources[-1], watched))

        conn.execute("UPDATE queue_messages SET visible_at = now() WHERE lane = 'interactive'")
        deadline = time.time() + 30
        while time.time() < deadline:
            if q("SELECT leased_by FROM queue_messages WHERE lane = 'interactive'") == [("edge-t",)]:
                break
            time.sleep(0.5)
        check("done, the edge takes voice messages again",
              q("SELECT leased_by FROM queue_messages WHERE lane = 'interactive'") == [("edge-t",)])
    finally:
        hub.terminate()
        app_server.shutdown()
        conn.close()
        subprocess.run(["docker", "rm", "-f", "eliezer-edgefiles-pg"], capture_output=True)

    failed = [n for n, ok in results if not ok]
    print(f"\n{len(results) - len(failed)}/{len(results)} passed")
    if failed:
        print("hub log:", os.path.join(SP, "hub.log"))
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
