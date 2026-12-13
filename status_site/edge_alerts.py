"""Alerts on edges: a Telegram message to the admin chats when an edge stops reporting,
and another when it is back.

An edge reports every few seconds while idle and every 20 s while it runs a file, so one
silent for EDGE_DOWN_SECONDS is gone: on 2026-12-10 the kernel killed three edges' bots
and nothing said so for 30 hours. Each edge is alerted once per absence (the
instances.alerted_down flag). An edge already silent for a day is old news, not an
alert: retired edges stay quiet.

The sweeper runs this every minute, under its lock, so one hub alerts once.
"""

import logging
import os
import time

import outbox
import stats

log = logging.getLogger(__name__)

DOWN_SECONDS = int(os.environ.get("EDGE_DOWN_SECONDS", "300"))
FORGET_SECONDS = 24 * 3600
# The chats that run the admin commands (control.py, which imports the queue and so
# can't be imported from it).
ADMIN_CHAT_IDS = sorted({c.strip() for c in os.environ.get("ADMIN_TG_CHAT_IDS", "").split(",") if c.strip()})


def sweep(cur):
    cur.execute(
        """
        UPDATE instances SET alerted_down = true
        WHERE NOT alerted_down
          AND last_seen < now() - make_interval(secs => %s)
          AND last_seen > now() - make_interval(secs => %s)
        RETURNING instance_id, last_ip, extract(epoch FROM now() - last_seen) AS age_seconds;
        """,
        (DOWN_SECONDS, FORGET_SECONDS),
    )
    down = cur.fetchall()
    cur.execute(
        """
        UPDATE instances SET alerted_down = false
        WHERE alerted_down AND last_seen > now() - make_interval(secs => %s)
        RETURNING instance_id, uptime_seconds;
        """,
        (stats.STALE_SECONDS,),
    )
    back = cur.fetchall()
    if not (down or back):
        return
    cur.execute("SELECT count(*) AS n FROM instances WHERE last_seen > now() - make_interval(secs => %s);",
                (stats.STALE_SECONDS,))
    live = cur.fetchone()["n"]
    lines = [f"⚠️ Edge {r['instance_id']} ({r['last_ip'] or 'no IP'}) has not reported for "
             f"{int(r['age_seconds'] // 60)} min" for r in down]
    lines += [f"✅ Edge {r['instance_id']} is back (up {int(r['uptime_seconds'] // 60)} min)" for r in back]
    lines.append(f"{live} edge{'' if live == 1 else 's'} live")
    text = "\n".join(lines)
    log.warning("edge alert: %s", text.replace("\n", "; "))
    for chat in ADMIN_CHAT_IDS:
        outbox.enqueue_text(cur, {"channel": "telegram", "address": chat, "quote": None}, text, time.time())
