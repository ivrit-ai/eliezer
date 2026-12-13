"""Fleet statistics: the events and aggregates behind the dashboard and /status.

Written by the hub itself as it moves messages (see queue_api.py and ingest.py).
"""

import hashlib
import os
import random
import threading
import time
from collections import defaultdict
from datetime import datetime, timezone

import psycopg
from psycopg.rows import dict_row

import notifier

DATABASE_URL = os.environ.get("DATABASE_URL", "")
STALE_SECONDS = int(os.environ.get("STALE_SECONDS", "90"))

# Events older than this are pruned; long enough to cover the 24h window with margin.
EVENT_RETENTION_SECONDS = 25 * 3600

# In-process per-minute message-count cache, so /api/stats can serve the 1h graph
# without re-aggregating the events table on every poll. Keyed by minute-bucket epoch
# (int seconds, floored to the minute) -> {instance_id: count}. The single site process
# is the sole writer for all instances' ingests, so this stays consistent across the
# fleet. Sync handlers run on FastAPI's threadpool, so every access is guarded by
# _series_lock. This is also why the site must run as a single uvicorn worker.
SERIES_MINUTES = 60  # 1h graph: 60 one-minute buckets, kept in-process
# The weekly graph needs hourly buckets going back further than events are retained, so
# those are persisted in the msg_hourly table (see init_db) and queried per poll (168 rows).
WEEK_HOURS = 7 * 24  # 1-week graph: 168 one-hour buckets

_series_lock = threading.Lock()
_series_counts = defaultdict(lambda: defaultdict(int))
_series_loaded = False


def _minute_epoch(ts):
    """Floor a datetime to its minute as an int epoch (seconds)."""
    return int(ts.timestamp()) // 60 * 60


def _ensure_series_loaded(cur):
    """One-time backfill of the cache from the DB (cold start / process restart)."""
    global _series_loaded
    if _series_loaded:
        return
    cur.execute(
        """
        SELECT instance_id,
               extract(epoch FROM date_trunc('minute', ts))::bigint AS m,
               count(*) AS cnt
        FROM events
        WHERE kind = 'message' AND ts > now() - make_interval(mins => %s)
        GROUP BY instance_id, date_trunc('minute', ts);
        """,
        (SERIES_MINUTES,),
    )
    for row in cur.fetchall():
        _series_counts[int(row["m"])][row["instance_id"]] = int(row["cnt"])
    _series_loaded = True


def _prune_series(now_epoch):
    cutoff = now_epoch - SERIES_MINUTES * 60
    for m in [m for m in _series_counts if m < cutoff]:
        del _series_counts[m]


def connect():
    return psycopg.connect(DATABASE_URL, row_factory=dict_row)


def init_db():
    with connect() as conn, conn.cursor() as cur:
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS totals (
              id INT PRIMARY KEY DEFAULT 1,
              messages BIGINT NOT NULL DEFAULT 0,
              transcriptions BIGINT NOT NULL DEFAULT 0,
              duration_seconds DOUBLE PRECISION NOT NULL DEFAULT 0,
              CHECK (id = 1)
            );
            """
        )
        cur.execute("INSERT INTO totals (id) VALUES (1) ON CONFLICT DO NOTHING;")
        # Messages sent to WhatsApp users: the number WhatsApp bills for.
        cur.execute(
            "ALTER TABLE totals ADD COLUMN IF NOT EXISTS wa_sent BIGINT NOT NULL DEFAULT 0;"
        )
        cur.execute(
            "ALTER TABLE totals ADD COLUMN IF NOT EXISTS tg_sent BIGINT NOT NULL DEFAULT 0;"
        )
        cur.execute(
            "ALTER TABLE totals ADD COLUMN IF NOT EXISTS nt_sent BIGINT NOT NULL DEFAULT 0;"
        )
        # WhatsApp numbers told once where transcripts went, and silent since: a
        # running count, so the dashboard never counts the table.
        cur.execute(
            "ALTER TABLE totals ADD COLUMN IF NOT EXISTS wa_told BIGINT NOT NULL DEFAULT 0;"
        )
        # Telegram groups the bot is in. Chat ids only; active turns off when it leaves.
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS telegram_groups (
              chat_id    TEXT PRIMARY KEY,
              active     BOOLEAN NOT NULL,
              first_seen TIMESTAMPTZ NOT NULL DEFAULT now(),
              updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
            );
            """
        )
        cur.execute(
            "ALTER TABLE totals ADD COLUMN IF NOT EXISTS dropped BIGINT NOT NULL DEFAULT 0;"
        )
        # WhatsApp messages ignored because their sender has not linked while WhatsApp
        # replies are off: how many users the move to Telegram has not reached yet.
        cur.execute(
            "ALTER TABLE totals ADD COLUMN IF NOT EXISTS dropped_unlinked BIGINT NOT NULL DEFAULT 0;"
        )
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS events (
              id BIGSERIAL PRIMARY KEY,
              ts TIMESTAMPTZ NOT NULL,
              instance_id TEXT NOT NULL,
              kind TEXT NOT NULL,
              duration_seconds DOUBLE PRECISION,
              user_hash TEXT,
              message_type TEXT
            );
            """
        )
        cur.execute("CREATE INDEX IF NOT EXISTS events_ts_idx ON events (ts);")
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS instances (
              instance_id TEXT PRIMARY KEY,
              last_seen TIMESTAMPTZ NOT NULL,
              uptime_seconds DOUBLE PRECISION NOT NULL DEFAULT 0,
              queue_depth INT
            );
            """
        )
        # Where each instance reports from, so an operator can find the machine behind
        # an instance_id. Exposed only on the token-protected /queue/edges.
        cur.execute("ALTER TABLE instances ADD COLUMN IF NOT EXISTS last_ip TEXT;")
        # Whether the admins were told this instance stopped reporting (edge_alerts.py).
        cur.execute("ALTER TABLE instances ADD COLUMN IF NOT EXISTS alerted_down BOOLEAN NOT NULL DEFAULT false;")
        # Persistent per-hour message counts for the weekly graph (events are pruned at
        # 25h, so a week of history must live in its own aggregate, surviving restarts).
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS msg_hourly (
              hour TIMESTAMPTZ NOT NULL,
              instance_id TEXT NOT NULL,
              cnt BIGINT NOT NULL DEFAULT 0,
              PRIMARY KEY (hour, instance_id)
            );
            """
        )
        conn.commit()


def reset_db():
    """Wipe all stats back to zero. Gated behind the RESET_DB env flag in install.sh so it
    only runs on an explicitly-flagged deploy (used to clear test data)."""
    with connect() as conn, conn.cursor() as cur:
        cur.execute("DELETE FROM events;")
        cur.execute("DELETE FROM instances;")
        cur.execute("DELETE FROM msg_hourly;")
        cur.execute("UPDATE totals SET messages = 0, transcriptions = 0, duration_seconds = 0 WHERE id = 1;")
        conn.commit()


def _event_ts(raw):
    """Accept a unix epoch (int/float) or ISO string; default to now."""
    if raw is None:
        return datetime.now(timezone.utc)
    if isinstance(raw, (int, float)):
        return datetime.fromtimestamp(raw, tz=timezone.utc)
    try:
        return datetime.fromtimestamp(float(raw), tz=timezone.utc)
    except (TypeError, ValueError):
        try:
            return datetime.fromisoformat(raw)
        except (TypeError, ValueError):
            return datetime.now(timezone.utc)


# Salted hash of a user's address, so distinct users can be counted without storing
# their numbers. Must match the salt the edges used, so counts stay continuous.
STATUS_USER_SALT = os.environ.get("STATUS_USER_SALT", "")


def user_hash(address):
    if not address:
        return None
    return hashlib.sha256((STATUS_USER_SALT + str(address)).encode()).hexdigest()[:16]


def write_events(cur, instance_id, events):
    """Record message/transcription events in the caller's transaction. Returns the
    minute buckets of the message events: pass them to cache_messages() once committed."""
    messages_delta = 0
    transcriptions_delta = 0
    duration_delta = 0.0
    message_minutes = []
    hour_counts = defaultdict(int)

    for ev in events:
        kind = ev.get("kind")
        if kind not in ("message", "transcription"):
            continue
        ts = _event_ts(ev.get("ts"))
        duration = ev.get("duration_seconds")
        cur.execute(
            """
            INSERT INTO events (ts, instance_id, kind, duration_seconds, user_hash, message_type)
            VALUES (%s, %s, %s, %s, %s, %s);
            """,
            (ts, instance_id, kind, duration, ev.get("user_hash"), ev.get("message_type")),
        )
        if kind == "message":
            messages_delta += 1
            message_minutes.append(_minute_epoch(ts))
            hour_counts[ts.replace(minute=0, second=0, microsecond=0)] += 1
        else:
            transcriptions_delta += 1
            duration_delta += float(duration or 0)

    for hour_dt, cnt in hour_counts.items():
        cur.execute(
            """
            INSERT INTO msg_hourly (hour, instance_id, cnt)
            VALUES (%s, %s, %s)
            ON CONFLICT (hour, instance_id) DO UPDATE
              SET cnt = msg_hourly.cnt + EXCLUDED.cnt;
            """,
            (hour_dt, instance_id, cnt),
        )

    if messages_delta or transcriptions_delta or duration_delta:
        cur.execute(
            """
            UPDATE totals
               SET messages = messages + %s,
                   transcriptions = transcriptions + %s,
                   duration_seconds = duration_seconds + %s
             WHERE id = 1;
            """,
            (messages_delta, transcriptions_delta, duration_delta),
        )

    # Opportunistic prune so events / hourly buckets don't grow without bound.
    if random.random() < 0.02:
        cur.execute(
            "DELETE FROM events WHERE ts < now() - make_interval(secs => %s);",
            (EVENT_RETENTION_SECONDS,),
        )
        cur.execute("DELETE FROM msg_hourly WHERE hour < now() - interval '8 days';")

    return message_minutes


def heartbeat(cur, instance_id, uptime_seconds, queue_depth, client_ip):
    """Mark an instance live, and remember where it reports from."""
    cur.execute(
        """
        INSERT INTO instances (instance_id, last_seen, uptime_seconds, queue_depth, last_ip)
        VALUES (%s, now(), %s, %s, %s)
        ON CONFLICT (instance_id) DO UPDATE
          SET last_seen = now(),
              uptime_seconds = EXCLUDED.uptime_seconds,
              queue_depth = EXCLUDED.queue_depth,
              last_ip = EXCLUDED.last_ip;
        """,
        (instance_id, uptime_seconds, queue_depth, client_ip),
    )


def set_telegram_group(cur, chat_id, active):
    """Record that the bot is (or is no longer) in a Telegram group."""
    cur.execute(
        "INSERT INTO telegram_groups (chat_id, active) VALUES (%s, %s) "
        "ON CONFLICT (chat_id) DO UPDATE SET active = EXCLUDED.active, updated_at = now() "
        "WHERE telegram_groups.active IS DISTINCT FROM EXCLUDED.active;",
        (str(chat_id), active),
    )


def cache_messages(cur, instance_id, message_minutes):
    """Add committed message events to the in-process 1h graph."""
    if not message_minutes:
        return
    with _series_lock:
        if not _series_loaded:
            # The backfill reads the events table, which already holds these just-
            # committed rows; adding them again would count them twice.
            _ensure_series_loaded(cur)
            return
        for m in message_minutes:
            _series_counts[m][instance_id] += 1


def compute_stats(queue_depth=None):
    """Everything /api/stats serves. queue_depth is the hub's live depth."""
    with connect() as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT messages, transcriptions, duration_seconds, dropped, wa_sent, tg_sent, nt_sent, wa_told, dropped_unlinked "
            "FROM totals WHERE id = 1;"
        )
        totals = cur.fetchone() or {
            "messages": 0, "transcriptions": 0, "duration_seconds": 0, "dropped": 0,
            "wa_sent": 0, "tg_sent": 0, "nt_sent": 0, "wa_told": 0, "dropped_unlinked": 0,
        }
        cur.execute(
            """
            SELECT count(DISTINCT user_id) AS n,
                   count(DISTINCT user_id) FILTER (WHERE channel = 'telegram') AS telegram,
                   count(DISTINCT user_id) FILTER (WHERE channel = 'notifier') AS notifier
              FROM identities WHERE channel <> 'whatsapp';
            """
        )
        linked = cur.fetchone()
        linked_users = int(linked["n"])
        cur.execute("SELECT count(*) AS n FROM telegram_groups WHERE active;")
        telegram_groups = int(cur.fetchone()["n"])

        cur.execute(
            """
            SELECT
              count(*) FILTER (WHERE ts > now() - interval '1 minute')  AS m1,
              count(*) FILTER (WHERE ts > now() - interval '5 minutes') AS m5,
              count(*) FILTER (WHERE ts > now() - interval '1 hour')    AS m60,
              count(*) FILTER (WHERE ts > now() - interval '24 hours')  AS m1440
            FROM events
            WHERE kind = 'message';
            """
        )
        msg = cur.fetchone()

        cur.execute(
            """
            SELECT
              count(*) AS n,
              avg(duration_seconds) AS avg_d,
              percentile_cont(0.5)  WITHIN GROUP (ORDER BY duration_seconds) AS median_d,
              percentile_cont(0.95) WITHIN GROUP (ORDER BY duration_seconds) AS p95_d
            FROM events
            WHERE kind = 'transcription' AND ts > now() - interval '1 hour';
            """
        )
        tr = cur.fetchone()

        cur.execute(
            """
            SELECT count(DISTINCT user_hash) AS u
            FROM events
            WHERE user_hash IS NOT NULL AND ts > now() - interval '24 hours';
            """
        )
        unique_users_24h = cur.fetchone()["u"]

        cur.execute(
            """
            SELECT instance_id, uptime_seconds, queue_depth,
                   extract(epoch FROM (now() - last_seen)) AS age_seconds
            FROM instances
            WHERE last_seen > now() - make_interval(secs => %s)
            ORDER BY instance_id;
            """,
            (STALE_SECONDS,),
        )
        instances = cur.fetchall()

        # Per-minute message counts over the last hour, served from the in-process cache
        # (zero-filled for a continuous x-axis). The cache is backfilled from the DB once
        # on cold start and kept current by ingest, so no aggregation runs per poll.
        with _series_lock:
            _ensure_series_loaded(cur)
            now_epoch = int(time.time()) // 60 * 60
            _prune_series(now_epoch)
            minutes = [now_epoch - (SERIES_MINUTES - 1 - i) * 60 for i in range(SERIES_MINUTES)]
            minute_series = [
                {"t": m, "count": sum(_series_counts.get(m, {}).values())}
                for m in minutes
            ]
            minute_host_ids = sorted({iid for c in _series_counts.values() for iid in c})
            minute_by_instance = [
                {
                    "instance_id": iid,
                    "counts": [_series_counts.get(m, {}).get(iid, 0) for m in minutes],
                }
                for iid in minute_host_ids
            ]

        # Per-hour message counts over the last week, from the persistent msg_hourly
        # aggregate (zero-filled to 168 buckets).
        cur.execute(
            """
            SELECT instance_id, extract(epoch FROM hour)::bigint AS h, cnt
            FROM msg_hourly
            WHERE hour > now() - make_interval(hours => %s)
            ORDER BY hour;
            """,
            (WEEK_HOURS,),
        )
        hour_rows = cur.fetchall()

    now_hour = int(time.time()) // 3600 * 3600
    hours = [now_hour - (WEEK_HOURS - 1 - i) * 3600 for i in range(WEEK_HOURS)]
    per_host_hour = defaultdict(dict)
    for row in hour_rows:
        per_host_hour[row["instance_id"]][int(row["h"])] = int(row["cnt"])
    week_series = [
        {"t": h, "count": sum(hc.get(h, 0) for hc in per_host_hour.values())}
        for h in hours
    ]
    week_by_instance = [
        {"instance_id": iid, "counts": [per_host_hour[iid].get(h, 0) for h in hours]}
        for iid in sorted(per_host_hour)
    ]


    return (
        {
            "totals": {
                "messages": totals["messages"],
                "transcriptions": totals["transcriptions"],
                "duration_seconds": totals["duration_seconds"],
                "dropped": totals["dropped"],
                "wa_sent": totals["wa_sent"],
                "tg_sent": totals["tg_sent"],
                "nt_sent": totals["nt_sent"],
                "wa_told": totals["wa_told"],
                "dropped_unlinked": totals["dropped_unlinked"],
            },
            "messages": {
                "last_1m": msg["m1"],
                "last_5m": msg["m5"],
                "last_1h": msg["m60"],
                "last_24h": msg["m1440"],
                "per_min_1h": round((msg["m60"] or 0) / 60.0, 2),
            },
            "transcriptions_1h": {
                "count": tr["n"],
                "avg_duration": tr["avg_d"],
                "median_duration": tr["median_d"],
                "p95_duration": tr["p95_d"],
            },
            "unique_users_24h": unique_users_24h,
            "linked_users": linked_users,
            "linked_telegram": int(linked["telegram"]),
            "linked_notifier": int(linked["notifier"]),
            # Where the status page sends people to install the app; absent when it is off.
            "notifier_url": notifier.PUBLIC_URL if notifier.enabled() else None,
            "telegram_groups": telegram_groups,
            "queue_depth": queue_depth,
            "instances": [
                {
                    "instance_id": i["instance_id"],
                    "uptime_seconds": i["uptime_seconds"],
                    "age_seconds": round(float(i["age_seconds"]), 1),
                }
                for i in instances
            ],
            "live_instances": len(instances),
            "messages_series_1h": minute_series,
            "messages_series_1h_by_instance": minute_by_instance,
            "messages_series_1w": week_series,
            "messages_series_1w_by_instance": week_by_instance,
            "generated_at": time.time(),
        }
    )
