"""FactorySentinel Console: a small web app over the live tables and the warehouse.

Serves the single-page console from ./static and a read-only JSON API over Postgres.
One write endpoint, POST /api/fault, writes runtime/faults.json exactly like
scripts/inject_fault.py, so faults can be injected from the UI during a demo.

Standard library only, plus psycopg2. Run inside the `console` service (docker-compose.yml).
"""

import json
import os
import re
from datetime import UTC, datetime, timedelta
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlparse

import psycopg2
import psycopg2.extras

STATIC = Path(__file__).parent / "static"
FAULT_FILE = Path(os.environ.get("FAULT_FILE", "/runtime/faults.json"))
FAULT_TYPES = {"spike", "drift", "malformed", "late", "duplicate"}


def connect():
    return psycopg2.connect(
        host=os.environ.get("POSTGRES_HOST", "postgres"),
        dbname=os.environ["POSTGRES_DB"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
        connect_timeout=3,
    )


def rows(sql, params=()):
    conn = connect()
    try:
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute(sql, params)
            return [dict(r) for r in cur.fetchall()]
    finally:
        conn.close()


def one(sql, params=()):
    found = rows(sql, params)
    return found[0] if found else {}


def overview():
    return one(
        """
        SELECT
          (SELECT round(count(*) / 10.0, 1) FROM live_readings
             WHERE ingest_time > now() - interval '10 seconds')              AS readings_per_s,
          (SELECT event_time FROM live_readings
             ORDER BY ingest_time DESC, event_time DESC LIMIT 1)              AS dataset_clock,
          (SELECT extract(epoch FROM now() - max(ingest_time))::int
             FROM live_readings)                                             AS seconds_since,
          (SELECT count(*) FROM live_readings)                                AS readings,
          (SELECT count(*) FROM alerts
             WHERE created_at > now() - interval '5 minutes')                AS alerts_5m,
          (SELECT count(*) FROM alerts
             WHERE scope = 'day'
               AND created_at > now() - interval '5 minutes')               AS day_alerts_5m,
          (SELECT count(*) FROM rejected_events
             WHERE rejected_at > now() - interval '5 minutes')               AS rejected_5m,
          (SELECT count(*) FROM agg_machine_day)                              AS finished_days
        """
    )


def machines():
    return rows(
        """
        SELECT m.machine_id, m.model, m.age_years,
               r.volt, r.rotate, r.pressure, r.vibration, r.source, r.ingest_time,
               b.worst_z, coalesce(b.status, 'normal') AS status,
               coalesce(a.recent, 0) AS recent_alerts, a.last_rule
        FROM dim_machine m
        LEFT JOIN LATERAL (
            SELECT volt, rotate, pressure, vibration, source, ingest_time FROM live_readings lr
            WHERE lr.machine_id = m.machine_id ORDER BY event_time DESC LIMIT 1) r ON true
        LEFT JOIN v_live_vs_baseline b ON b.machine_id = m.machine_id
        LEFT JOIN LATERAL (
            SELECT count(*) AS recent, (array_agg(rule ORDER BY created_at DESC))[1] AS last_rule
            FROM alerts al
            WHERE al.machine_id = m.machine_id
              AND al.created_at > now() - interval '2 minutes') a ON true
        ORDER BY m.machine_id
        """
    )


def machine(machine_id):
    return {
        "info": one(
            """SELECT m.machine_id, m.model, m.age_years, b.days AS baseline_days,
                      round(b.volt_mean::numeric, 1) AS volt_mean, round(b.rotate_mean::numeric,
                          1) AS rotate_mean,
                      round(b.pressure_mean::numeric, 1) AS pressure_mean,
                      round(b.vibration_mean::numeric, 1) AS vibration_mean
               FROM dim_machine m LEFT JOIN v_machine_baseline b USING (machine_id)
               WHERE m.machine_id = %s""",
            (machine_id,),
        ),
        "readings": rows(
            """SELECT event_time, ingest_time, volt, rotate, pressure, vibration, source FROM (
                 SELECT * FROM live_readings WHERE machine_id = %s
                 ORDER BY ingest_time DESC, event_time DESC LIMIT 72) x
               ORDER BY ingest_time, event_time""",
            (machine_id,),
        ),
        "z": one("SELECT * FROM v_live_vs_baseline WHERE machine_id = %s", (machine_id,)),
        "alerts": rows(
            """SELECT created_at, rule, severity, scope, round(value::numeric, 1) AS value,
                threshold, event_time
               FROM alerts WHERE machine_id = %s ORDER BY created_at DESC LIMIT 8""",
            (machine_id,),
        ),
    }


def alerts():
    return rows(
        """SELECT alert_id, created_at, machine_id, rule, severity, scope,
                  round(value::numeric, 1) AS value, threshold, event_time
           FROM alerts ORDER BY created_at DESC LIMIT 40"""
    )


def rejected():
    return rows(
        """SELECT rejected_at, reason, left(raw_payload, 80) AS payload
           FROM rejected_events ORDER BY rejected_at DESC LIMIT 12"""
    )


def scorecard():
    return one("SELECT * FROM v_alert_scorecard")


def quality():
    return rows("SELECT check_name, failed_rows, detail FROM v_quality_checks ORDER BY check_name")


def write_fault(machine_id, kind, seconds):
    """Same file format as scripts/inject_fault.py."""
    now = datetime.now(UTC)
    stamp = now.strftime("%Y-%m-%dT%H:%M:%SZ")
    faults = []
    if FAULT_FILE.exists():
        try:
            faults = json.loads(FAULT_FILE.read_text())
        except ValueError:
            faults = []
    faults = [f for f in faults if f["until"] > stamp and f["machine_id"] != machine_id]
    if kind != "clear":
        until = (now + timedelta(seconds=seconds)).strftime("%Y-%m-%dT%H:%M:%SZ")
        faults.append({"machine_id": machine_id, "type": kind, "until": until})
    FAULT_FILE.write_text(json.dumps(faults, indent=2))
    FAULT_FILE.chmod(0o666)  # the container runs as root; let scripts/inject_fault.py edit it too
    return {"active": faults}


ROUTES = {
    "/api/overview": overview,
    "/api/machines": machines,
    "/api/alerts": alerts,
    "/api/rejected": rejected,
    "/api/scorecard": scorecard,
    "/api/quality": quality,
}


def to_json(value):
    return json.dumps(
        value, default=lambda v: v.isoformat() if hasattr(v, "isoformat") else float(v)
    )


class Handler(SimpleHTTPRequestHandler):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, directory=str(STATIC), **kwargs)

    def log_message(self, fmt, *args):  # quiet: the console polls every 2 seconds
        pass

    def send_json(self, payload, status=200):
        body = to_json(payload).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        url = urlparse(self.path)
        try:
            if url.path in ROUTES:
                return self.send_json(ROUTES[url.path]())
            match = re.fullmatch(r"/api/machine/(\d{1,3})", url.path)
            if match:
                return self.send_json(machine(int(match.group(1))))
            if url.path == "/api/health":
                return self.send_json({"ok": True})
        except psycopg2.Error as e:
            return self.send_json({"error": str(e).splitlines()[0]}, 503)
        if url.path.startswith("/api/"):
            return self.send_json({"error": "not found"}, 404)
        return super().do_GET()

    def do_POST(self):
        if urlparse(self.path).path != "/api/fault":
            return self.send_json({"error": "not found"}, 404)
        length = int(self.headers.get("Content-Length", "0") or 0)
        try:
            body = json.loads(self.rfile.read(min(length, 4096)) or b"{}")
            machine_id, kind = int(body["machine"]), str(body["type"])
            seconds = max(5, min(int(body.get("seconds", 20)), 300))
        except (ValueError, KeyError, TypeError):
            return self.send_json({"error": "need machine, type, seconds"}, 400)
        if not 1 <= machine_id <= 100 or kind not in FAULT_TYPES | {"clear"}:
            allowed = "machine 1-100, type spike|drift|malformed|late|duplicate|clear"
            return self.send_json({"error": allowed}, 400)
        try:
            return self.send_json(write_fault(machine_id, kind, seconds))
        except OSError as e:
            return self.send_json({"error": f"cannot write fault file: {e}"}, 500)


if __name__ == "__main__":
    port = int(os.environ.get("CONSOLE_PORT", "8090"))
    print(f"FactorySentinel Console on http://localhost:{port}", flush=True)
    ThreadingHTTPServer(("0.0.0.0", port), Handler).serve_forever()
